// Run 9router's own RTK on fixtures and save its output; tests/parity.rs checks ours matches.
// Usage: node bench/parity.mjs ../9router
import { writeFileSync, mkdirSync } from 'node:fs';
import { resolve } from 'node:path';
const { compressMessages } = await import(resolve(process.argv[2], 'open-sse/rtk/index.js'));

const n = (count, f) => Array.from({ length: count }, (_, i) => f(i)).join('\n');
const cases = {
  'git status': ['bash', 'On branch main\nYour branch is up to date.\n\nChanges to be committed:\n' + n(12, (i) => `\tmodified:   src/a${i}.rs`) + '\n\nChanges not staged for commit:\n' + n(15, (i) => `\tmodified:   src/b${i}.rs`) + '\n\nUntracked files:\n' + n(14, (i) => `\tnew/c${i}.txt`) + '\n'],
  'git status porcelain': ['bash', n(20, (i) => ` M src/file${i}.js`) + '\n' + n(5, (i) => `?? tmp/${i}`) + '\nUU src/x.js\n'],
  'git status clean': ['bash', 'On branch main\nnothing to commit, working tree clean\n' + ' '.repeat(600)],
  pytest: ['bash', '============================= test session starts ==============================\n' + n(40, (i) => `tests/test_${i}.py .....`) + '\n=================================== FAILURES ===================================\n_______ test_x _______\n    assert 1 == 2\n=========================== short test summary info ============================\nFAILED tests/test_x.py\n'],
  'go test': ['bash', n(12, (i) => JSON.stringify({ Action: 'run', Package: 'p/a', Test: `T${i}` }) + '\n' + JSON.stringify({ Action: 'pass', Package: 'p/a', Test: `T${i}` })) + '\n' + JSON.stringify({ Action: 'output', Package: 'p/b', Test: 'TBad', Output: '    x_test.go:3: boom\n' }) + '\n' + JSON.stringify({ Action: 'fail', Package: 'p/b', Test: 'TBad' }) + '\n' + JSON.stringify({ Action: 'skip', Package: 'p/b', Test: 'TS' }) + '\n'],
  'build output': ['bash', n(8, (i) => `npm warn deprecated pkg${i}@1.0.0: old`) + '\n\n\n' + n(10, (i) => `   Compiling crate${i} v0.1.0`) + '\n' + n(9, (i) => `warning: unused variable ${i}`) + '\nerror: could not compile\nadded 30 packages in 3s\n'],
  find: ['bash', n(60, (i) => `./src/dir${i % 25}/file${i}.ts`)],
  tree: ['bash', '.\n' + n(60, (i) => `├── file_number_${i}.md`) + '\n\n3 directories, 60 files\n'],
  ls: ['bash', 'total 96\ndrwxr-xr-x  5 me staff   160 Jan  1 10:00 .\ndrwxr-xr-x  5 me staff   160 Jan  1 10:00 ..\ndrwxr-xr-x  5 me staff   160 Jan  1 10:00 node_modules\ndrwxr-xr-x  5 me staff   160 Jan  1 10:00 src\n' + n(20, (i) => `-rw-r--r--  1 me staff  ${i * 900} Jan  1 10:00 file ${i}.${['js', 'md', 'rs'][i % 3]}`) + '\n'],
  'search list': ['glob', "Result of search in '/w' (total 60 files):\n" + n(60, (i) => `- /w/pkg${i % 4}/mod/file${i}.py`)],
  'dedup log': ['bash', n(20, () => 'retrying connection to database') + '\n' + n(20, (i) => `step ${i}`) + '\n' + n(9, () => 'waiting')],
  'ansi and carriage return': ['bash', n(40, (i) => `\x1b[32mprogress 10%\rprogress 100% item ${i % 2}\x1b[0m   `)],
  'non-ascii': ['bash', 'é✓😀'.repeat(400) + '\n' + n(12, () => 'একই লাইন বারবার')],
  'disabled: git diff': ['bash', 'diff --git a/x b/x\n@@ -1 +1 @@\n' + n(60, () => '+same line')],
  'disabled: git log': ['bash', n(20, (i) => `commit ${'a'.repeat(39)}${i % 10}\nAuthor: x\n\n    same\n`)],
  'disabled: grep': ['bash', n(60, (i) => `src/a.rs:${i}:let x = 1;`)],
  'disabled: read numbered': ['bash', n(300, (i) => `${i + 1}\tsame`)],
  'disabled: smart truncate': ['bash', n(300, (i) => `value ${i} ${'x'.repeat(i % 7)}`)],
  'read tool untouched': ['Read', n(40, () => 'retrying connection to database')],
  'under 500 bytes': ['bash', n(10, () => 'same')],
};
const out = Object.entries(cases).map(([name, [tool, input]]) => {
  const body = { messages: [
    { role: 'assistant', tool_calls: [{ id: 'c1', function: { name: tool } }] },
    { role: 'tool', tool_call_id: 'c1', content: input },
  ] };
  compressMessages(body, true);
  return { name, tool, input, expected: body.messages[1].content };
});
mkdirSync('tests/fixtures', { recursive: true });
writeFileSync('tests/fixtures/rtk.json', JSON.stringify(out, null, 1) + '\n');
for (const c of out) console.log(c.name.padEnd(28), Buffer.byteLength(c.input), '->', Buffer.byteLength(c.expected));
