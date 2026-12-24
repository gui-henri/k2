import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readdirSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { replay } from '../replay.mjs';

const dir = fileURLToPath(new URL('../examples/regressions/',import.meta.url));
const cases = readdirSync(dir).filter(name => name.endsWith('.json')).sort();
assert.ok(cases.includes('p1.json'));
for (const name of cases) {
  test('regressão de cobrança ' + name, () => {
    const fixture = JSON.parse(readFileSync(join(dir,name),'utf8').replace(/^\uFEFF/,''));
    for (const mode of ['control','fixed']) {
      let report;
      assert.doesNotThrow(() => { report = replay(fixture,mode); });
      assert.equal(report.effects,mode === 'control' ? 2 : 1);
      assert.equal(report.attempts,2);
      assert.deepEqual(replay(fixture,mode),report);
    }
  });
}
