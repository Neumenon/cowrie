/**
 * Node.js stdio runner wrapping `CowrieMcpMediator` (`mcp-mediator.mjs`).
 * Re-exports all mediator helpers so existing Node imports keep working unchanged.
 */

import { spawn } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import readline from "node:readline";

import {
  CowrieMcpMediator,
  DEFAULT_VIRTUALIZE_BYTES,
  MAX_VIRTUAL_ENTRIES,
  StatelessChallengeVerifier,
  classifyMcpTool,
  findSecretPath,
  isSecretPath,
  isUntrustedSourceTool,
  normalizeRpcId,
  parseStrictJson,
} from "./mcp-mediator.mjs";

export {
  CowrieMcpMediator,
  DEFAULT_VIRTUALIZE_BYTES,
  MAX_VIRTUAL_ENTRIES,
  StatelessChallengeVerifier,
  classifyMcpTool,
  findSecretPath,
  isSecretPath,
  isUntrustedSourceTool,
  normalizeRpcId,
  parseStrictJson,
};

const NONCE_MAGIC = Buffer.from("CWNL0002", "ascii");

function openDurableNonceCallbacks(nonceLedgerPath) {
  if (!nonceLedgerPath) return { initial: [], onConsume: null };
  fs.mkdirSync(path.dirname(nonceLedgerPath), { recursive: true });
  const fd = fs.openSync(nonceLedgerPath, fs.constants.O_RDWR | fs.constants.O_CREAT, 0o600);
  const st = fs.fstatSync(fd);
  const initial = [];
  if (st.size === 0) {
    fs.writeSync(fd, NONCE_MAGIC);
    fs.fsyncSync(fd);
  } else {
    const raw = Buffer.alloc(st.size);
    fs.readSync(fd, raw, 0, st.size, 0);
    if (raw.length < 8 || !raw.subarray(0, 8).equals(NONCE_MAGIC) || (raw.length - 8) % 24 !== 0) {
      fs.closeSync(fd);
      throw new Error(`Corrupt nonce ledger: ${nonceLedgerPath}`);
    }
    for (let off = 8; off < raw.length; off += 24) {
      initial.push(raw.subarray(off, off + 16).toString("hex"));
    }
  }
  const onConsume = (nonceHex, expirySecs) => {
    const rec = Buffer.alloc(24);
    Buffer.from(nonceHex, "hex").copy(rec, 0);
    rec.writeBigUInt64LE(BigInt(expirySecs), 16);
    fs.writeSync(fd, rec);
    fs.fsyncSync(fd);
  };
  return { initial, onConsume };
}

export function runStdioMcpProxy(cw, options, cmdArgs) {
  if (!cmdArgs || cmdArgs.length === 0) {
    process.stderr.write("mcp-proxy requires `-- <mcp_cmd> [args...]`\n");
    process.exit(2);
  }
  const { initial, onConsume } = openDurableNonceCallbacks(options?.nonceLedgerPath);
  const resolveRealpath = (p) => {
    const expanded = p.startsWith("~/") ? path.join(os.homedir(), p.slice(2)) : p;
    try { return fs.realpathSync(expanded); } catch { return expanded; }
  };
  const mediator = new CowrieMcpMediator(cw, {
    ...options,
    resolveRealpath,
    onNonceConsume: onConsume,
  });
  for (const nh of initial) mediator.spentNonces.add(nh);
  const child = spawn(cmdArgs[0], cmdArgs.slice(1), {
    stdio: ["pipe", "pipe", "inherit"],
  });
  child.on("error", (err) => {
    process.stderr.write(`Failed to spawn MCP server '${cmdArgs[0]}': ${err.message}\n`);
    process.exit(1);
  });

  const childRl = readline.createInterface({ input: child.stdout, crlfDelay: Infinity });
  childRl.on("line", (line) => {
    if (!line.trim()) return;
    const out = mediator.handleServerLine(line);
    process.stdout.write(`${out}\n`);
  });

  const stdinRl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
  stdinRl.on("line", (line) => {
    if (!line.trim()) return;
    const res = mediator.handleClientLine(line);
    if (res.localResponse) {
      process.stdout.write(`${res.localResponse}\n`);
    } else if (res.forwardLine) {
      child.stdin.write(`${res.forwardLine}\n`);
    }
  });
  stdinRl.on("close", () => {
    child.stdin.end();
  });

  child.on("exit", (code) => {
    process.exit(code ?? 0);
  });
}
