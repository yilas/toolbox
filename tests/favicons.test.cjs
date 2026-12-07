"use strict";

const test = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const crypto = require("node:crypto");

const root = path.resolve(__dirname, "..");

test("Every Toolbox tool has a local, dedicated multi-resolution ICO", () => {
  const pages = fs.readdirSync(path.join(root, "tools"))
    .filter(name => name.endsWith(".html"))
    .map(name => ({ page: "tools/" + name, icon: name === "security-advisories-sources.html"
      ? "security-advisories" : path.basename(name, ".html") }));
  pages.push({ page: "watch/index.html", icon: "it-watch" });
  const digests = new Map();

  for (const { page, icon } of pages) {
    const html = fs.readFileSync(path.join(root, page), "utf8");
    const head = html.match(/<head\b[^>]*>[\s\S]*?<\/head>/i);
    assert.ok(head, page);
    const links = [...head[0].matchAll(/<link\b[^>]*\brel=["'](?:shortcut\s+)?icon["'][^>]*>/gi)];
    assert.equal(links.length, 1, page);
    const href = links[0][0].match(/\bhref=["']([^"']+)["']/i);
    assert.ok(href, page);
    assert.equal(href[1], "../assets/icons/" + icon + "/favicon.ico", page);
    const bytes = fs.readFileSync(path.resolve(root, path.dirname(page), href[1]));
    assert.equal(bytes.readUInt16LE(0), 0, page);
    assert.equal(bytes.readUInt16LE(2), 1, page);
    const count = bytes.readUInt16LE(4);
    assert.equal(count, 3, page);
    const sizes = [];
    for (let i = 0; i < count; i++) {
      const entry = 6 + 16 * i;
      const size = bytes[entry];
      assert.equal(bytes[entry + 1], size, page);
      assert.equal(bytes.readUInt16LE(entry + 6), 32, page);
      const length = bytes.readUInt32LE(entry + 8);
      const offset = bytes.readUInt32LE(entry + 12);
      assert.ok(offset >= 6 + 16 * count && length > 40 && offset + length <= bytes.length, page);
      assert.equal(bytes.readUInt32LE(offset), 40, page);
      assert.equal(bytes.readInt32LE(offset + 4), size, page);
      assert.equal(bytes.readInt32LE(offset + 8), 2 * size, page);
      sizes.push(size);
    }
    assert.deepEqual(sizes, [16, 32, 48], page);
    const digest = crypto.createHash("sha256").update(bytes).digest("hex");
    if (digests.has(digest)) assert.equal(digests.get(digest), icon, page);
    else digests.set(digest, icon);
  }

  const portal = fs.readFileSync(path.join(root, "index.html"), "utf8");
  assert.match(portal, /<link\s+rel="icon"\s+href="favicon\.ico"/i);
  assert.ok(fs.existsSync(path.join(root, "favicon.ico")));
});
