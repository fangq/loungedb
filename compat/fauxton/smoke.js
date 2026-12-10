// Walks Fauxton's pages against a server: each page must show what it is about; console
// errors and failed requests are listed.
const { chromium } = require('playwright');
const BASE = process.env.BASE || 'http://lounge:15984';
const auth = { Authorization: 'Basic ' + Buffer.from('adm:pass').toString('base64') };
(async () => {
  const browser = await chromium.launch();
  const page = await browser.newPage();
  const problems = [];
  let where = 'start', fails = 0;
  page.on('console', m => { if (m.type() === 'error') problems.push(`[${where}] console: ${m.text().slice(0, 300)}`); });
  page.on('pageerror', e => problems.push(`[${where}] pageerror: ${String(e).slice(0, 300)}`));
  page.on('response', async r => {
    const u = r.url();
    if (r.status() >= 400 && !u.includes('blog.couchdb.org') && !u.includes('verifytestdb')) {
      let body = ''; try { body = (await r.text()).slice(0, 200); } catch (e) {}
      problems.push(`[${where}] ${r.request().method()} ${u.replace(BASE, '')} -> ${r.status()} ${body}`);
    }
  });
  const text = async () => (await page.locator('#dashboard-content, body').first().innerText()).replace(/\s+/g, ' ');
  const check = async (name, hash, expect, act) => {
    where = name;
    if (hash !== null) await page.goto(`${BASE}/_utils/${hash}`);
    await page.waitForTimeout(2000);
    if (act) { try { await act(); await page.waitForTimeout(2000); } catch (e) { problems.push(`[${name}] action: ${String(e).slice(0, 200)}`); } }
    const t = await text();
    const missing = expect.filter(e => !t.toLowerCase().includes(e.toLowerCase()));
    if (missing.length) fails++;
    console.log(`${missing.length ? 'FAIL' : 'ok  '} ${name}${missing.length ? ' (missing ' + JSON.stringify(missing) + '): ' + t.slice(0, 300) : ''}`);
  };
  const node = (await (await fetch(`${BASE}/_membership`, { headers: auth })).json()).all_nodes[0];
  await page.goto(`${BASE}/_utils/#login`);
  await page.waitForTimeout(1500);
  await page.fill('#username', 'adm');
  await page.fill('#password', 'pass');
  await page.click('#login-btn');
  await page.waitForTimeout(2000);
  await check('databases', '#/_all_dbs', ['fx', '_users', '_replicator']);
  await check('create database', '#/_all_dbs', ['madebyui'], async () => {
    await page.click('text=Create Database');
    await page.fill('#js-new-database-name', 'madebyui');
    await page.click('#js-create-database');
    await page.waitForTimeout(1500);
    await page.goto(`${BASE}/_utils/#/_all_dbs`);
  });
  await check('verify install', '#/verifyinstall', ['Your CouchDB installation is working'], async () => {
    await page.click('#start');
    await page.waitForTimeout(6000);
  });
  await check('all docs', '#/database/fx/_all_docs', ['d1', 'd2', '_design/v']);
  await check('document', '#/database/fx/d1', ['"n": 1']);
  await check('mango query', '#/database/fx/_find', ['d1', 'd2'], async () => {
    await page.click('text=Run Query');
  });
  await check('mango indexes', '#/database/fx/_index', ['_all_docs']);
  await check('view', '#/database/fx/_design/v/_view/n', ['d1', 'd2']);
  await check('design info', '#/database/fx/_design/v/_info', ['_design/v Metadata', 'Index Information']);
  await check('changes', '#/database/fx/_changes', ['d1', 'd2']);
  await check('permissions', '#/database/fx/permissions', ['Admins', 'Members']);
  await check('new view', '#/database/fx/new_view', ['Map function']);
  await check('config', `#/_config/${node}`, ['couchdb', 'chttpd']);
  await check('cors', `#/_config/${node}/cors`, ['CORS']);
  await check('replication', '#/replication', ['Replicator']);
  await check('new replication', '#/replication/_create', ['Source']);
  await check('active tasks', '#/activetasks', ['Active Tasks']);
  await check('setup', '#/setup', ['single node']);
  await check('docs', '#/documentation', ['Documentation']);
  // writes through the pages
  const api = async (m, p, b) => (await fetch(`${BASE}${p}`, { method: m, headers: { ...auth, 'Content-Type': 'application/json' }, body: b && JSON.stringify(b) })).json();
  await check('create document', '#/database/fx/_new', ['ui-doc'], async () => {
    await page.waitForSelector('.ace_editor');
    await page.evaluate(() => ace.edit(document.querySelector('.ace_editor')).setValue(JSON.stringify({ _id: 'ui-doc', made: 'by fauxton' }, null, 2)));
    await page.click('#save-doc-btn');
    await page.waitForTimeout(1500);
    await page.goto(`${BASE}/_utils/#/database/fx/_all_docs`);
  });
  console.log('     ui-doc via API: ' + JSON.stringify((await api('GET', '/fx/ui-doc')).made));
  await check('edit document', '#/database/fx/ui-doc', ['edited'], async () => {
    await page.waitForSelector('.ace_editor');
    await page.evaluate(() => { const e = ace.edit(document.querySelector('.ace_editor')); const d = JSON.parse(e.getValue()); d.made = 'edited'; e.setValue(JSON.stringify(d, null, 2)); });
    await page.click('#save-doc-btn');
    await page.waitForTimeout(1500);
    await page.goto(`${BASE}/_utils/#/database/fx/ui-doc`);
  });
  await check('create index', '#/database/fx/_index', ['foo'], async () => {
    await page.click('text=Create Index');
    await page.waitForTimeout(1500);
  });
  console.log('     indexes via API: ' + JSON.stringify((await api('GET', '/fx/_index')).indexes.map(i => i.name)));
  await check('add member', '#/database/fx/permissions', ['bob'], async () => {
    await page.locator('input[placeholder="Username"]').last().fill('bob');
    await page.locator('button[aria-label="Add username"]').last().click();
  });
  console.log('     security via API: ' + JSON.stringify(await api('GET', '/fx/_security')));
  await check('add config option', `#/_config/${node}`, ['fauxtontest'], async () => {
    await page.click('#add-option-button');
    await page.fill('#add-option-popover input[placeholder="Section"]', 'fauxtontest');
    await page.fill('#add-option-popover input[placeholder="Name"]', 'k');
    await page.fill('#add-option-popover input[placeholder="Value"]', 'v');
    await page.click('#add-option-btn-create');
  });
  console.log('     config via API: ' + JSON.stringify(await api('GET', `/_node/${node}/_config/fauxtontest`)));
  await api('PUT', '/fxcopy');
  await api('POST', '/_replicator', { _id: 'fx-to-copy', source: `${BASE.replace('//', '//adm:pass@')}/fx`, target: `${BASE.replace('//', '//adm:pass@')}/fxcopy` });
  await page.waitForTimeout(3000);
  await check('replication listed', '#/replication', ['fxcopy', 'completed']);

  const made = await (await fetch(`${BASE}/madebyui`, { headers: auth })).json();
  console.log('madebyui via API: ' + JSON.stringify(made.db_name));
  console.log(`\n${fails} page(s) failed; problems (${problems.length}):`);
  for (const p of [...new Set(problems)]) console.log(p);
  await browser.close();
})();
