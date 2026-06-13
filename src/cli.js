'use strict';

// Small CLI helpers shared by the seed, load, and test scripts (so the arg
// parser and sleep aren't copy-pasted across entry points).

// Parse a numeric flag in either `--name=5` or `--name 5` form.
function arg(name, def) {
  const eq = process.argv.find((a) => a.startsWith(`--${name}=`));
  if (eq) return Number(eq.split('=')[1]);
  const idx = process.argv.indexOf(`--${name}`);
  if (idx >= 0 && process.argv[idx + 1] !== undefined) return Number(process.argv[idx + 1]);
  return def;
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

module.exports = { arg, sleep };
