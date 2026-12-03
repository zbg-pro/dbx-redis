#!/usr/bin/env node
// 本地给 .dbxp 签名（复现 DBX 官方 packager 的 signature.json 格式）：
//   signature.json = { algorithm:"ed25519", key_id, signature: base64(sign(checksums.json 原始字节)) }
//
// 用法:
//   node scripts/sign-local.mjs <unsigned.dbxp> <output.dbxp> <key-id> <signing-key.env>
//
// signing-key.env 由 `npx @dbx-app/plugin-cli keygen <key-id>` 生成，
// 内含 DBX_PLUGIN_SIGNING_KEY（base64 Ed25519 seed）。
// 签名后需在 DBX 里把该 key 的「公钥」加入可信密钥，才能安装。
import { readFileSync, writeFileSync, mkdtempSync, rmSync, mkdirSync } from 'node:fs';
import { execFileSync } from 'node:child_process';
import { createPrivateKey, sign } from 'node:crypto';
import { tmpdir } from 'node:os';
import path from 'node:path';

const [input, output, keyId, envFile] = process.argv.slice(2);
if (!input || !output || !keyId || !envFile) {
  console.error('用法: node scripts/sign-local.mjs <unsigned.dbxp> <output.dbxp> <key-id> <signing-key.env>');
  process.exit(2);
}

function readEnv(file) {
  const text = readFileSync(file, 'utf8');
  const vars = {};
  for (const line of text.split('\n')) {
    const match = line.match(/^\s*(?:export\s+)?([A-Z0-9_]+)=(.*)\s*$/);
    if (match) vars[match[1]] = match[2].replace(/^["']|["']$/g, '');
  }
  return vars;
}

const env = readEnv(envFile);
const seedB64 = env.DBX_PLUGIN_SIGNING_KEY;
if (!seedB64) {
  console.error('env 文件中缺少 DBX_PLUGIN_SIGNING_KEY');
  process.exit(2);
}
const seed = Buffer.from(seedB64, 'base64');
if (seed.length !== 32) {
  console.error(`DBX_PLUGIN_SIGNING_KEY 应为 32 字节 seed，实际 ${seed.length} 字节`);
  process.exit(2);
}

// Ed25519 PKCS#8 DER 前缀 + 32 字节 seed
const PKCS8_PREFIX = Buffer.from('302e020100300506032b657004220420', 'hex');
const privateKey = createPrivateKey({
  key: Buffer.concat([PKCS8_PREFIX, seed]),
  format: 'der',
  type: 'pkcs8',
});

const work = mkdtempSync(path.join(tmpdir(), 'dbxp-sign-'));
try {
  execFileSync('unzip', ['-q', input, '-d', work], { stdio: 'inherit' });

  const checksumsPath = path.join(work, 'checksums.json');
  const checksumsBytes = readFileSync(checksumsPath);
  const signature = sign(null, checksumsBytes, privateKey);

  const signatureJson = JSON.stringify(
    { algorithm: 'ed25519', key_id: keyId, signature: signature.toString('base64') },
    null,
    2
  );
  writeFileSync(path.join(work, 'signature.json'), `${signatureJson}\n`);

  const outDir = path.dirname(path.resolve(output));
  mkdirSync(outDir, { recursive: true });
  rmSync(path.resolve(output), { force: true }); // zip 对已存在文件是追加/更新，必须先删

  // 显式列出条目，保证 zip 内路径不带 "./" 前缀（DBX 按路径匹配 checksums）
  execFileSync('zip', ['-qrD', path.resolve(output), 'assets', 'bin', 'manifest.json', 'ui', 'checksums.json', 'signature.json'], {
    cwd: work,
    stdio: 'inherit',
  });

  console.log(`已签名: ${output}`);
  console.log(`key_id: ${keyId}`);
  console.log(`公钥(需加入 DBX 可信密钥): ${env.DBX_PLUGIN_SIGNING_PUBLIC_KEY || '(env 中未提供)'}`);
} finally {
  rmSync(work, { recursive: true, force: true });
}
