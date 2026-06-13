'use strict';

// Tiny timestamped logger. Keeps log lines greppable for the load-test evidence
// (assignment 5.2 accepts log excerpts).

function ts() {
  return new Date().toISOString();
}

module.exports = {
  info: (...a) => console.log(ts(), ...a),
  warn: (...a) => console.warn(ts(), 'WARN', ...a),
  error: (...a) => console.error(ts(), 'ERROR', ...a),
};
