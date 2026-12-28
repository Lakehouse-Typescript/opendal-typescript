import { execFileSync } from 'node:child_process';
import { mkdtemp, readFile, writeFile, rm, symlink, mkdir, readdir } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import assert from 'node:assert/strict';

const dir = await mkdtemp(join(tmpdir(), 'opendal-consumer-'));
const run = (cmd, args, cwd = dir) =>
  execFileSync(cmd, args, { cwd, encoding: 'utf8', stdio: ['ignore', 'pipe', 'inherit'] });
try {
  const [pack] = JSON.parse(
    run('npm', ['pack', '--json', '--ignore-scripts', '--pack-destination', dir], process.cwd()),
  );
  for (const path of [
    'dist/index.js',
    'dist/index.d.ts',
    'README.md',
    'FEATURES.md',
    'GUIDE.md',
    'LICENSE',
    'NOTICE',
    'examples/quickstart.mjs',
  ])
    assert.ok(
      pack.files.some((file) => file.path === path),
      path,
    );
  for (const file of pack.files)
    assert.match(
      file.path,
      /^(dist\/|examples\/|README\.md$|FEATURES\.md$|GUIDE\.md$|LICENSE$|NOTICE$|package\.json$)/,
    );
  await writeFile(join(dir, 'package.json'), JSON.stringify({ type: 'module', private: true }));
  run('npm', [
    'install',
    '--offline',
    '--no-audit',
    '--no-fund',
    '--ignore-scripts',
    '--omit=optional',
    join(dir, pack.filename),
  ]);
  const modules = join(dir, 'node_modules');
  const installed = (await readdir(modules)).filter((name) => !name.startsWith('.'));
  assert.deepEqual(installed, ['opendal-typescript']);
  for (const [file, output] of [
    ['quickstart', 'region,total\ntoday.csv 21 bytes'],
    ['transfer', 'id,city\n1,Berlin\n2,Tokyo'],
    ['versioning', 'version two\nversion one'],
  ]) {
    const source = await readFile(join(modules, 'opendal-typescript', 'examples', file + '.mjs'), 'utf8');
    await writeFile(join(dir, file + '.mjs'), source);
    assert.equal(run(process.execPath, [file + '.mjs']).trim(), output);
  }
  const test = await readFile('test/types.ts', 'utf8');
  await writeFile(join(dir, 'consumer.ts'), test.replace('../src/index.js', 'opendal-typescript'));
  await mkdir(join(modules, '@types'), { recursive: true });
  await symlink(resolve('node_modules/@types/node'), join(modules, '@types/node'), 'junction');
  run(resolve('node_modules/.bin/tsc'), [
    '--module',
    'NodeNext',
    '--target',
    'ES2023',
    '--types',
    'node',
    '--lib',
    'es2023',
    '--strict',
    '--noEmit',
    'consumer.ts',
  ]);
  const check = `
    const {Operator}=require('opendal-typescript');
    const assert=require('node:assert/strict');
    const memory=new Operator('memory');
    memory.writeSync('file','ok');
    assert.equal(memory.readTextSync('file'),'ok');
    async function main(){
      for (const op of [new Operator('s3',{bucket:'sample'}),new Operator('azblob',{account_name:'sample',container:'objects'}),new Operator('gcs',{bucket:'sample'})]) {
        await assert.rejects(op.read('test'),{kind:'ConfigInvalid'});
      }
    }
    main().catch(e=>{console.error(e);process.exitCode=1;});
  `;
  run(process.execPath, ['--input-type=commonjs', '-e', check]);
  console.log(
    `Verified ${pack.filename} · ${pack.size} bytes · clean install, examples, ESM, CommonJS and strict types`,
  );
} finally {
  await rm(dir, { recursive: true, force: true });
}
