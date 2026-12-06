/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

import { createRequire } from 'node:module';

/** `undefined` until the first read, `null` when `package.json` cannot be read. */
let cached: string | null | undefined;

/**
 * The version of this package, from its `package.json`, or `undefined` when the file cannot be
 * read. The path holds for the source layout (`src/`) and the compiled layout (`dist/`), because
 * both sit one level below the package root, and npm always publishes `package.json`.
 */
export function packageVersion(): string | undefined {
  if (cached === undefined) {
    try {
      const require = createRequire(import.meta.url);

      cached = (require('../package.json') as { version?: string }).version ?? null;
    } catch {
      cached = null;
    }
  }

  return cached ?? undefined;
}
