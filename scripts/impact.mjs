import { readFileSync } from 'node:fs';
import { impact } from '../impact.mjs';
try {
  const report = impact(JSON.parse(readFileSync(process.argv[2],'utf8')));
  console.log(JSON.stringify(report));
  process.exitCode = report.issues.length ? 1 : 0;
} catch (error) {
  console.error(JSON.stringify({code:'INVALID_INPUT',message:error.message}));
  process.exitCode = 2;
}
