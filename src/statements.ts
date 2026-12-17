/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

import { CamusError } from './errors.js';
import { CamusErrorCode } from './error-codes.js';
import { hasReturningKeyword, isPlainIdentifier, skipLeadingWith } from './sql-syntax.js';
import type { Parameters } from './values/encode.js';

/**
 * Classifies a statement by its leading keywords.
 *
 * The server decides what a statement means; these lists only decide which route the driver sends
 * it to and whether it is worth preparing. A statement this module classifies wrongly still runs
 * correctly, because the data route forwards a schema statement to the same implementation — it
 * simply takes an extra parse and dispatch on the way.
 */

/**
 * The schema statements that go to the server's DDL route rather than its data route.
 *
 * An older server does not forward, and refuses such a statement on the data route as an unknown
 * node, so this list is also what keeps the driver working against one.
 *
 * `REFRESH MATERIALIZED VIEW` is deliberately absent. It is a write, not schema: it replaces a
 * relation's contents and reports how many rows it wrote, which the DDL route has no shape to
 * return.
 */
const DDL_PREFIXES = [
  'CREATE TABLE',
  'DROP TABLE',
  'ALTER TABLE',
  // TRUNCATE is schema, not a write: the server retires the table's whole key space and commits a
  // replicated schema entry instead of deleting rows. The TABLE keyword is optional, so the prefix
  // stops at the verb and covers both spellings.
  'TRUNCATE',
  'CREATE UNIQUE INDEX',
  'CREATE INDEX',
  'DROP INDEX',
  // Views. "CREATE VIEW" does not cover "CREATE OR REPLACE VIEW", because the test is a prefix
  // test, so each spelling needs its own entry. The IF EXISTS and IF NOT EXISTS variants do fall
  // under the base prefixes, because the condition follows the object keyword.
  'CREATE VIEW',
  'CREATE OR REPLACE VIEW',
  'DROP VIEW',
  'ALTER VIEW',
  'CREATE MATERIALIZED VIEW',
  'DROP MATERIALIZED VIEW',
  'ALTER MATERIALIZED VIEW',
  // Sequences. ALTER SEQUENCE covers both the option form and RENAME TO. COMMENT ON SEQUENCE is
  // here although COMMENT ON for every other object is not: the data route handles those itself,
  // but released servers refuse a sequence comment there as an unknown statement, and only the
  // DDL route runs it.
  'CREATE SEQUENCE',
  'DROP SEQUENCE',
  'ALTER SEQUENCE',
  'COMMENT ON SEQUENCE',
  // Row triggers that run C# extension code. TRIGGER is not a reserved word, but no other
  // statement starts with these two words.
  'CREATE TRIGGER',
  'DROP TRIGGER',
  // Extension assemblies installed in a database: CREATE EXTENSION, ALTER EXTENSION … UPDATE, and
  // DROP EXTENSION.
  'CREATE EXTENSION',
  'ALTER EXTENSION',
  'DROP EXTENSION',
  // Inline functions, whose C# body is dollar-quoted text. ALTER FUNCTION is the OWNER TO form.
  'CREATE FUNCTION',
  'CREATE OR REPLACE FUNCTION',
  'DROP FUNCTION',
  'ALTER FUNCTION',
  // Inline procedures, whose C# body is dollar-quoted text, as for a function. ALTER PROCEDURE is the
  // OWNER TO form. CALL is not here: it runs a procedure and is a write. See `DML_PREFIXES`.
  'CREATE PROCEDURE',
  'CREATE OR REPLACE PROCEDURE',
  'DROP PROCEDURE',
  'ALTER PROCEDURE',
];

/**
 * The statements that run on the non-query route and report an affected-row count.
 *
 * `UPSERT INTO` is an `INSERT … ON CONFLICT (primary key) DO UPDATE`, so it is a write like
 * `INSERT`. Sent as a query, the server refuses it without `RETURNING` (`CADB0407`), and with
 * `RETURNING` it would run without the autocommit options and report no row count. `UPSERT` is not a
 * reserved word, but no other statement starts with it.
 *
 * `CALL` runs a procedure of a C# extension, or an inline procedure. The server runs it only on the
 * non-query route, and answers it with an affected-row count and no result set, as it does a write
 * without `RETURNING`.
 */
const DML_PREFIXES = ['INSERT', 'UPSERT', 'UPDATE', 'DELETE', 'CALL'];

const CALL_PREFIXES = ['CALL'];

/**
 * The statements the server accepts a registration for: the repeatable data statements, whose
 * whole point is running many times with different values. Schema and administration statements
 * are one-shot and are excluded on the server too, so this list mirrors that rather than guessing.
 *
 * A statement that starts with a parenthesis is a query: a set operation whose first operand has
 * its own `ORDER BY` or `LIMIT`, as in `(SELECT …) UNION SELECT …`.
 */
const PREPARABLE_PREFIXES = ['SELECT', '(', 'INSERT', 'UPSERT', 'UPDATE', 'DELETE', 'SHOW'];

/**
 * The statements that own their internal transaction, which the server refuses inside an explicit
 * one.
 *
 * `TRUNCATE` is the only member today. It commits a replicated schema entry, and a later rollback
 * of the caller's transaction cannot undo that entry — so the server refuses the statement rather
 * than promise a rollback it cannot deliver. The driver refuses it before the round trip, because
 * the outcome is already known and a local message can name the fix.
 */
const OWN_TRANSACTION_PREFIXES = ['TRUNCATE'];

/** A placeholder as the server's lexer reads one: `@`, then ASCII letters, digits, or `_`. */
const PLACEHOLDER = /^@[A-Za-z0-9_]+$/;

/** True when the statement goes to the DDL route. */
export function isDdlStatement(sql: string): boolean {
  return startsWithAny(sql, DDL_PREFIXES);
}

/** True when the statement writes rows and reports how many. */
export function isDmlStatement(sql: string): boolean {
  return startsWithAny(sql, DML_PREFIXES);
}

/** True when the statement is a `CALL`, which the server runs only on the non-query route. */
export function isCallStatement(sql: string): boolean {
  return startsWithAny(sql, CALL_PREFIXES);
}

/**
 * True when the statement is an `INSERT`, `UPSERT`, `UPDATE`, or `DELETE` with a `RETURNING` list, which
 * sends back the rows it wrote. The keyword test skips literals, comments, delimited names, and
 * placeholders.
 */
export function isWriteReturning(sql: string): boolean {
  return isDmlStatement(sql) && !isCallStatement(sql) && hasReturningKeyword(sql);
}

/**
 * Composes `CALL name(@a, @b, ...)` for a procedure on the server: a procedure of a C# extension, or an
 * inline procedure that `CREATE PROCEDURE` made.
 *
 * The arguments follow the order of the parameter object's keys, because a procedure takes its
 * arguments by position. A key that is a whole number, such as `'0'`, comes first in JavaScript
 * whatever its place in the object literal, so use names. A procedure name is a plain identifier. The
 * server reads it as written, or between backticks when it is a keyword (``CALL `order`()``, server
 * 0.20.1 and later), so the name goes out in the form the caller gave. Any other text is refused
 * here, before a request. The parameter names become SQL text too, so each one must be a placeholder
 * the server reads as one token.
 *
 * @throws {TypeError} when the procedure name is not a plain identifier, alone or between backticks.
 * @throws {CamusError} `InvalidParameter` when a parameter name is empty or is not a placeholder.
 */
export function callStatement(procedure: string, parameters?: Parameters): string {
  const name = procedure.trim();

  if (!isPlainIdentifier(name) && !isDelimitedPlainIdentifier(name)) {
    throw new TypeError(
      `'${name}' is not a procedure name. The procedure name must be a plain identifier: a letter ` +
        "or '_', then letters, digits, or '_'. Put a name that is a keyword between backticks, as in `order`.",
    );
  }

  const placeholders = Object.keys(parameters ?? {}).map((key) => {
    if (key.length === 0) {
      throw new CamusError(CamusErrorCode.InvalidParameter, 'A parameter name cannot be empty.');
    }

    const placeholder = key.startsWith('@') ? key : `@${key}`;

    // The key becomes SQL text, not a bound value, so it must be a placeholder the server lexes as
    // one token. Anything else could close the argument list and append a statement.
    if (!PLACEHOLDER.test(placeholder)) {
      throw new CamusError(
        CamusErrorCode.InvalidParameter,
        `'${key}' is not a parameter name for CALL. A parameter name must be ASCII letters, digits, ` +
          "or '_', with an optional leading '@'.",
      );
    }

    return placeholder;
  });

  return `CALL ${name}(${placeholders.join(', ')})`;
}

/** True for a plain identifier between backticks, the form of a procedure name that is a keyword. */
function isDelimitedPlainIdentifier(name: string): boolean {
  return (
    name.length > 2 && name.startsWith('`') && name.endsWith('`') && isPlainIdentifier(name.slice(1, -1))
  );
}

/** True when the statement may be registered as a prepared statement. */
export function isPreparableStatement(sql: string): boolean {
  return startsWithAny(sql, PREPARABLE_PREFIXES);
}

/** True when the statement cannot run inside an explicit transaction. */
export function runsInOwnTransaction(sql: string): boolean {
  return startsWithAny(sql, OWN_TRANSACTION_PREFIXES);
}

/**
 * True when the statement begins with one of the prefixes, ignoring case.
 *
 * The keywords of a prefix may be separated by any run of whitespace, including a line break, as
 * they may be in SQL: `COMMENT  ON\nSEQUENCE` is the same statement as `COMMENT ON SEQUENCE`, and
 * a strict match would send it to a route that refuses it.
 *
 * Leading comments and a leading `WITH` clause are skipped first, so `WITH s AS (…) UPDATE …` is an
 * `UPDATE`: it goes to the non-query route, as the server runs it, and it can be prepared. The server
 * writes the clause out at parse time, so the prepared statement is the one after it.
 */
function startsWithAny(sql: string, prefixes: readonly string[]): boolean {
  const trimmed = skipLeadingWith(sql);

  for (const prefix of prefixes) {
    if (startsWithKeywords(trimmed, prefix)) return true;
  }

  return false;
}

function startsWithKeywords(text: string, prefix: string): boolean {
  let position = 0;
  let wordStart = 0;

  while (wordStart < prefix.length) {
    if (wordStart > 0) {
      // At least one whitespace character must separate two keywords.
      const separatorStart = position;
      while (position < text.length && /\s/.test(text[position]!)) position++;
      if (position === separatorStart) return false;
    }

    const space = prefix.indexOf(' ', wordStart);
    const wordEnd = space === -1 ? prefix.length : space;
    const length = wordEnd - wordStart;

    if (text.length - position < length) return false;

    if (text.slice(position, position + length).toUpperCase() !== prefix.slice(wordStart, wordEnd)) {
      return false;
    }

    position += length;
    wordStart = wordEnd + 1;
  }

  return true;
}
