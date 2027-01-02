import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createRequire } from 'node:module';
import { mkdirSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const require = createRequire(import.meta.url);
const { chromium } = require(process.env.PLAYWRIGHT_MODULE || 'playwright');
const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const port = Number(process.env.AURORA_E2E_PORT || 5199);
const externalBase = process.env.AURORA_E2E_BASE_URL?.trim();
const baseUrl = externalBase || `http://127.0.0.1:${port}`;
const dataDir = mkdtempSync(path.join(tmpdir(), 'chaldea-aurora-smoke-'));
const chromiumHome = path.join(dataDir, 'chromium-home');

let server;
let browser;

async function launchBrowser() {
	mkdirSync(path.join(chromiumHome, '.config'), { recursive: true });
	const explicit = process.env.CHROMIUM_EXECUTABLE?.trim();
	const candidates = explicit
		? [{ executablePath: explicit }]
		: process.platform === 'linux'
			? [
					{},
					{ executablePath: '/usr/bin/chromium' },
					{ executablePath: '/usr/lib/chromium/chromium' }
				]
			: [{}];
	const errors = [];
	for (const candidate of candidates) {
		try {
			const launched = await chromium.launch({
				headless: true,
				args: ['--no-sandbox'],
				...candidate,
				env: candidate.executablePath
					? {
							...process.env,
							HOME: chromiumHome,
							XDG_CONFIG_HOME: path.join(chromiumHome, '.config')
						}
					: process.env
			});
			const label = candidate.executablePath ?? 'Playwright bundled Chromium';
			console.log(`[smoke] browser: ${await launched.version()} (${label})`);
			return launched;
		} catch (error) {
			errors.push(error);
		}
	}
	if (explicit) throw errors[0];
	throw new AggregateError(
		errors,
		'No Chromium browser could be launched (tried Playwright bundled browser and system paths)'
	);
}

async function waitForServer(url, timeoutMs = 30_000) {
	const deadline = Date.now() + timeoutMs;
	while (Date.now() < deadline) {
		if (server && (server.exitCode !== null || server.signalCode !== null)) {
			throw new Error(
				`Aurora dev server exited before becoming ready (code ${server.exitCode ?? server.signalCode})`
			);
		}
		try {
			const res = await fetch(url);
			if (res.ok) return;
		} catch {
			// Vite is still starting.
		}
		await new Promise((resolve) => setTimeout(resolve, 200));
	}
	throw new Error(`Aurora dev server did not become ready at ${url}`);
}

async function assertNoHorizontalOverflow(page, routeLabel) {
	const { scrollWidth, innerWidth } = await page.evaluate(() => ({
		scrollWidth: document.documentElement.scrollWidth,
		innerWidth: window.innerWidth
	}));
	assert.ok(
		scrollWidth <= innerWidth,
		`${routeLabel} has horizontal overflow (${scrollWidth}px > ${innerWidth}px)`
	);
}

async function main() {
	if (!externalBase) {
		server = spawn(
			process.execPath,
			[
				path.join(root, 'node_modules/vite/bin/vite.js'),
				'dev',
				'--host',
				'127.0.0.1',
				'--port',
				String(port),
				'--strictPort'
			],
			{
				cwd: root,
				env: {
					...process.env,
					AURORA_MOCK: '1',
					AURORA_DISABLE_AUTH: '1',
					AURORA_DATA_DIR: dataDir
				},
				stdio: ['ignore', 'ignore', 'pipe']
			}
		);
		server.stderr?.on('data', (chunk) => process.stderr.write(`[vite] ${chunk}`));
		await waitForServer(baseUrl);
	}

	browser = await launchBrowser();
	const context = await browser.newContext({ viewport: { width: 1440, height: 1000 } });
	const page = await context.newPage();
	const pageErrors = [];
	page.on('pageerror', (err) => pageErrors.push(err.message));

	// 1. Settings drawers start collapsed, expand via TOC, validate, and save against the mock API.
	await page.goto(`${baseUrl}/system`, { waitUntil: 'networkidle' });
	await page.getByRole('button', { name: 'Settings', exact: true }).click();
	await page.getByText('Validated Uplink Settings').waitFor();
	const openaiToc = page
		.getByRole('navigation', { name: 'Settings sections' })
		.getByRole('button', { name: /OpenAI Router/ });
	await openaiToc.waitFor();
	const openaiDrawerToggle = page.locator('#settings-group-openai-router button[aria-expanded]');
	assert.equal(
		await openaiDrawerToggle.getAttribute('aria-expanded'),
		'false',
		'Settings drawers must start collapsed by default'
	);
	const maxBody = page.locator('#setting-openai\\.max_body_bytes');
	assert.equal(
		await maxBody.isVisible(),
		false,
		'Collapsed Settings drawer inputs must remain hidden before expansion'
	);
	await openaiToc.click();
	assert.equal(
		await openaiDrawerToggle.getAttribute('aria-expanded'),
		'true',
		'Clicking a TOC item must expand its Settings drawer'
	);
	await maxBody.waitFor({ state: 'visible' });
	await maxBody.fill('1');
	await page.getByText('1 field error').waitFor();
	assert.equal(
		await page.getByRole('button', { name: /Save Settings/ }).isDisabled(),
		true,
		'Save must be disabled while a field has a validation error'
	);
	const currentMaxBody = await maxBody.inputValue();
	const nextMaxBody = currentMaxBody === '524288' ? '262144' : '524288';
	await maxBody.fill(nextMaxBody);
	await page.getByText('1 unsaved change').waitFor();
	await page.getByRole('button', { name: /Save Settings/ }).click();
	await page.getByText('Saved 1 setting').waitFor();
	assert.equal(await maxBody.inputValue(), nextMaxBody);

	// 2. Sleep/wake on the Models page; unified-memory mock nodes expose no L1 option.
	await page.goto(`${baseUrl}/models`, { waitUntil: 'networkidle' });
	const groupCard = page
		.locator('article')
		.filter({ has: page.getByRole('heading', { name: 'ds41f', exact: true }) })
		.first();
	await groupCard.waitFor();
	const sleepSelect = groupCard.getByLabel('Sleep level for ds41f');
	await sleepSelect.waitFor();
	const options = await sleepSelect
		.locator('option')
		.evaluateAll((nodes) => nodes.map((node) => node.value));
	assert.deepEqual(options, ['auto', '2'], 'mock unified-memory nodes must not offer level 1');
	await groupCard.getByRole('button', { name: 'Sleep', exact: true }).click();
	await page.getByText(/Sleeping L2/).waitFor({ timeout: 10_000 });
	const closeLogs = page.getByRole('button', { name: 'Close logs' });
	if (await closeLogs.isVisible().catch(() => false)) await closeLogs.click();

	await groupCard.getByRole('button', { name: 'Wake', exact: true }).click();
	await page.getByText(/Sleeping L2/).waitFor({ state: 'detached', timeout: 10_000 });
	await groupCard.getByRole('button', { name: 'Sleep', exact: true }).waitFor();

	// 3. Group log Clear survives an SSE reconnect: the mock replays retained output on connect.
	await groupCard.getByRole('button', { name: 'Logs', exact: true }).click();
	const drawer = page.locator('aside[aria-label="Live Logs"]');
	await drawer.waitFor();
	const launchLine = drawer.getByText(/Flare Orbit launch/).first();
	await launchLine.waitFor();
	await drawer.getByRole('button', { name: 'Clear logs' }).click();
	await page.waitForFunction(
		() =>
			!document
				.querySelector('aside[aria-label="Live Logs"]')
				?.textContent?.includes('Flare Orbit launch')
	);
	assert.equal(await drawer.getByText(/Flare Orbit launch/).count(), 0);
	const disconnected = await page.evaluate(async () => {
		const res = await fetch('/api/mock/logs/disconnect', {
			method: 'POST',
			headers: { 'Content-Type': 'application/json' },
			body: JSON.stringify({ group: 'ds41f' })
		});
		return res.json();
	});
	assert.ok((disconnected.disconnected ?? 0) >= 1, 'mock should close the active group log stream');
	await drawer.getByText('--- stream reconnected ---').waitFor({ timeout: 20_000 });
	const liveLine = '[smoke] live output after reconnect';
	const appended = await page.evaluate(async (line) => {
		const res = await fetch('/api/mock/logs/append', {
			method: 'POST',
			headers: { 'Content-Type': 'application/json' },
			body: JSON.stringify({ group: 'ds41f', line })
		});
		return { status: res.status, body: await res.text() };
	}, liveLine);
	assert.equal(appended.status, 200, appended.body);
	await drawer.getByText(liveLine, { exact: false }).waitFor({ timeout: 5_000 });
	assert.equal(
		await drawer.getByText(/Flare Orbit launch/).count(),
		0,
		'cleared group logs must not reappear after reconnect replay'
	);

	// 3a. Logs drawer word-wrap toggle: enabled by default, toggles horizontal scroll, and persists.
	const wrapCheckbox = drawer.getByLabel('Word wrap');
	const logViewport = drawer.locator('[data-word-wrap]');
	assert.equal(await wrapCheckbox.isChecked(), true, 'log word wrap must default to ON');
	assert.equal(await logViewport.getAttribute('data-word-wrap'), 'on');
	const wideLine = `[smoke-wide] ${'column-token-'.repeat(24)}END`;
	const appendedWide = await page.evaluate(async (line) => {
		const res = await fetch('/api/mock/logs/append', {
			method: 'POST',
			headers: { 'Content-Type': 'application/json' },
			body: JSON.stringify({ group: 'ds41f', line })
		});
		return { status: res.status, body: await res.text() };
	}, wideLine);
	assert.equal(appendedWide.status, 200, appendedWide.body);
	await drawer.getByText('[smoke-wide]', { exact: false }).waitFor({ timeout: 5_000 });
	const wrappedMetrics = await logViewport.evaluate((el) => ({
		scrollWidth: el.scrollWidth,
		clientWidth: el.clientWidth
	}));
	assert.ok(
		wrappedMetrics.scrollWidth <= wrappedMetrics.clientWidth + 1,
		`wrapped log viewport must not overflow horizontally (${wrappedMetrics.scrollWidth} > ${wrappedMetrics.clientWidth})`
	);
	await wrapCheckbox.uncheck();
	assert.equal(await logViewport.getAttribute('data-word-wrap'), 'off');
	const unwrappedMetrics = await logViewport.evaluate((el) => ({
		scrollWidth: el.scrollWidth,
		clientWidth: el.clientWidth
	}));
	assert.ok(
		unwrappedMetrics.scrollWidth > unwrappedMetrics.clientWidth,
		`unwrapped log viewport must allow horizontal scroll (${unwrappedMetrics.scrollWidth} <= ${unwrappedMetrics.clientWidth})`
	);
	await assertNoHorizontalOverflow(page, 'desktop /models with unwrapped logs drawer');
	await page.evaluate(() => {
		const el = document.querySelector('aside[aria-label="Live Logs"] [data-word-wrap]');
		if (el) el.scrollLeft = 120;
	});
	await page.reload({ waitUntil: 'networkidle' });
	const reloadedCard = page
		.locator('article')
		.filter({ has: page.getByRole('heading', { name: 'ds41f', exact: true }) })
		.first();
	await reloadedCard.getByRole('button', { name: 'Logs', exact: true }).click();
	await drawer.waitFor();
	assert.equal(
		await drawer.getByLabel('Word wrap').isChecked(),
		false,
		'word wrap OFF preference must persist across reload'
	);
	await drawer.getByLabel('Word wrap').check();
	assert.equal(await drawer.locator('[data-word-wrap]').getAttribute('data-word-wrap'), 'on');
	const scrollLeftAfterWrap = await drawer
		.locator('[data-word-wrap]')
		.evaluate((el) => el.scrollLeft);
	assert.equal(scrollLeftAfterWrap, 0, 'enabling word wrap must reset horizontal scrollLeft');
	await drawer.getByRole('button', { name: 'Close logs' }).click();

	// 3b. Desktop /gateway flow (MUST run BEFORE Step 4 installs fake timers):
	// Overview & Usage KPI band + charts, Virtual Keys mint/rotate/revoke, and Requests protocol filter.
	await page
		.getByRole('navigation', { name: 'Main navigation' })
		.getByRole('link', { name: 'Gateway', exact: true })
		.click();
	await page.getByRole('heading', { name: 'Inference Gateway', exact: true }).waitFor();
	const usageSummary = page.getByRole('region', { name: 'Gateway usage summary' });
	await usageSummary.waitFor();
	for (const kpi of ['Total Requests', 'Total Tokens', 'KV Prefix Reuse', 'Active Streams']) {
		await usageSummary.getByText(kpi, { exact: true }).waitFor();
	}
	await page.getByText('Requests / Hour', { exact: true }).waitFor();
	await page.getByText('Tokens / Hour', { exact: true }).waitFor();
	await page.locator('.uplot canvas').first().waitFor({ state: 'visible' });
	await assertNoHorizontalOverflow(page, 'desktop /gateway (usage)');

	const gatewayTabs = page.getByRole('navigation', { name: 'Gateway sections' });
	await gatewayTabs.getByRole('button', { name: /Virtual Keys/ }).click();
	await page.getByRole('button', { name: 'Mint Virtual Key', exact: true }).click();
	const mintDialog = page.getByRole('dialog', { name: 'Mint virtual key' });
	await mintDialog.waitFor();
	await mintDialog.getByPlaceholder(/open-webui/).fill('e2e-smoke-key');
	await mintDialog.getByPlaceholder(/Optional owner/).fill('Playwright smoke key');
	await mintDialog.getByRole('button', { name: 'Mint Key', exact: true }).click();

	const secretDialog = page.getByRole('dialog', { name: 'Virtual key secret' });
	await secretDialog.waitFor();
	await secretDialog.getByText('Virtual Key Minted', { exact: true }).waitFor();
	const mintedSecret = await secretDialog.getByText(/sk-chaldea-vk_/).textContent();
	assert.match(mintedSecret ?? '', /sk-chaldea-vk_[A-Za-z0-9_-]+_[A-Za-z0-9_-]+/);
	await secretDialog.getByRole('button', { name: 'I have saved this key', exact: true }).click();
	await secretDialog.waitFor({ state: 'detached' });

	const smokeKeyRow = page.locator('li').filter({ hasText: 'e2e-smoke-key' }).first();
	await smokeKeyRow.waitFor();
	await smokeKeyRow.getByRole('button', { name: 'Rotate', exact: true }).click();
	const rotateDialog = page.getByRole('dialog', { name: 'Rotate e2e-smoke-key' });
	await rotateDialog.waitFor();
	await rotateDialog.getByRole('button', { name: 'Rotate Secret', exact: true }).click();
	await secretDialog.waitFor();
	await secretDialog.getByText('Virtual Key Rotated', { exact: true }).waitFor();
	const rotatedSecret = await secretDialog.getByText(/sk-chaldea-vk_/).textContent();
	assert.match(rotatedSecret ?? '', /sk-chaldea-vk_[A-Za-z0-9_-]+_[A-Za-z0-9_-]+/);
	await secretDialog.getByRole('button', { name: 'I have saved this key', exact: true }).click();
	await secretDialog.waitFor({ state: 'detached' });

	await smokeKeyRow.getByRole('button', { name: 'Revoke', exact: true }).click();
	const revokeDialog = page.getByRole('dialog', { name: 'Revoke e2e-smoke-key' });
	await revokeDialog.waitFor();
	await revokeDialog.getByRole('button', { name: 'Revoke Permanently', exact: true }).click();
	await smokeKeyRow.getByText('Revoked', { exact: true }).waitFor();
	assert.equal(
		await smokeKeyRow.getByRole('button', { name: 'Rotate', exact: true }).count(),
		0,
		'Revoked keys must not expose Rotate action'
	);

	await gatewayTabs.getByRole('button', { name: 'Requests', exact: true }).click();
	await page.getByLabel('Filter by protocol').selectOption('continuations');
	await page.getByText('/flare.continuations.v1.ContinuationService/').first().waitFor();
	await assertNoHorizontalOverflow(page, 'desktop /gateway (requests)');

	// 4. Finished Flare-update logs auto-collapse five minutes after the server finish time.
	await page.goto(`${baseUrl}/system`, { waitUntil: 'networkidle' });
	await page.getByText('FLEET HYPERFLARE UPDATE', { exact: false }).waitFor();
	await page.clock.install();
	const started = await page.evaluate(async () => {
		const res = await fetch('/api/flare-update/start', {
			method: 'POST',
			headers: { 'Content-Type': 'application/json' },
			body: JSON.stringify({ force: true })
		});
		return res.json();
	});
	assert.ok(started.job?.id, 'mock Flare update job should start');
	let finished = false;
	for (let attempt = 0; attempt < 80; attempt += 1) {
		const snapshot = await (await fetch(`${baseUrl}/api/flare-update`)).json();
		if (snapshot.job?.state === 'succeeded') {
			finished = true;
			break;
		}
		await new Promise((resolve) => setTimeout(resolve, 250));
	}
	assert.equal(finished, true, 'mock Flare update job should finish');
	await page.getByRole('button', { name: /Close Logs/ }).waitFor({ timeout: 10_000 });
	await page.clock.fastForward(301_000);
	await page.getByRole('button', { name: /Show Logs/ }).waitFor({ timeout: 10_000 });

	assert.deepEqual(pageErrors, [], `page errors: ${pageErrors.join('; ')}`);
	await context.close();

	// 5. Mobile 390x844 smoke pass in an isolated context (real timers, /mobile 404, 0 overflow, More drawer & Settings jump-bar).
	const mobileContext = await browser.newContext({ viewport: { width: 390, height: 844 } });
	try {
		const mobilePage = await mobileContext.newPage();
		const mobilePageErrors = [];
		mobilePage.on('pageerror', (err) => mobilePageErrors.push(err.message));

		const legacyMobileRes = await mobilePage.goto(`${baseUrl}/mobile`, {
			waitUntil: 'networkidle'
		});
		assert.equal(
			legacyMobileRes?.status(),
			404,
			'Legacy /mobile iframe route must be removed and return 404'
		);

		for (const route of [
			'/',
			'/models',
			'/services',
			'/catalog',
			'/benchmarks',
			'/gateway',
			'/system'
		]) {
			await mobilePage.goto(`${baseUrl}${route}`, { waitUntil: 'networkidle' });
			await mobilePage.getByRole('navigation', { name: 'Primary navigation' }).waitFor();
			await assertNoHorizontalOverflow(mobilePage, `mobile 390x844 ${route}`);
			if (route === '/') {
				const mobileVersion = mobilePage.locator('header a[href*="CHANGELOG.md"]');
				await mobileVersion.waitFor({ state: 'visible' });
				const headerBox = await mobilePage.locator('header').first().boundingBox();
				assert.ok(
					headerBox && headerBox.height <= 64,
					`mobile header with brand version lockup should stay compact (got ${headerBox?.height ?? 0}px)`
				);
				const heroTitle = mobilePage.locator('section.cockpit-card h2').first();
				await heroTitle.waitFor({ state: 'visible' });
				const box = await heroTitle.boundingBox();
				assert.ok(
					box && box.width >= 250,
					`mobile FlareHeroCard title should stack full-width instead of squeezing beside action buttons (got ${box?.width ?? 0}px)`
				);
				const nodeName = mobilePage.locator('section.cockpit-card h3').first();
				await nodeName.waitFor({ state: 'visible' });
				const nodeClipped = await nodeName.evaluate((el) => el.scrollWidth > el.clientWidth);
				assert.equal(
					nodeClipped,
					false,
					'mobile NodeCard hostname must not truncate on 390px viewport'
				);
			}
		}

		// Open mobile "More" drawer and verify /gateway + version/CHANGELOG footer links.
		await mobilePage.getByRole('button', { name: 'More', exact: true }).click();
		const moreDrawer = mobilePage.getByRole('dialog', { name: 'More Tools' });
		await moreDrawer.waitFor();
		const drawerGatewayLink = moreDrawer.locator('a[href="/gateway"]');
		await drawerGatewayLink.waitFor({ state: 'visible' });
		await moreDrawer.locator('a[href*="CHANGELOG.md"]').waitFor({ state: 'visible' });
		await drawerGatewayLink.click();
		await mobilePage.getByRole('heading', { name: 'Inference Gateway', exact: true }).waitFor();
		await assertNoHorizontalOverflow(mobilePage, 'mobile 390x844 /gateway via More drawer');
		const gatewayTableFits = await mobilePage
			.locator('table')
			.first()
			.evaluate((table) => {
				const wrapper = table.parentElement;
				return wrapper ? table.scrollWidth <= wrapper.clientWidth + 1 : true;
			});
		assert.equal(
			gatewayTableFits,
			true,
			'mobile Gateway Top Models table must fit 390px without clipping Errors column'
		);

		// Navigate to /system Settings and verify the mobile jump-bar expands sections without overflow.
		await mobilePage.goto(`${baseUrl}/system`, { waitUntil: 'networkidle' });
		const recipesInput = mobilePage.getByLabel('One-run recipes:');
		await recipesInput.waitFor({ state: 'visible' });
		const recipesBox = await recipesInput.boundingBox();
		assert.ok(
			recipesBox && recipesBox.width >= 150,
			`mobile One-run recipes input must stay usable and non-overlapping (got ${recipesBox?.width ?? 0}px)`
		);
		const settingsTab = mobilePage.getByRole('button', { name: 'Settings', exact: true });
		const settingsTabBox = await settingsTab.boundingBox();
		assert.ok(
			settingsTabBox && settingsTabBox.x + settingsTabBox.width <= 390,
			'mobile System Settings tab must be visible in-viewport without hidden horizontal scroll'
		);
		await settingsTab.click();
		await mobilePage.getByText('Validated Uplink Settings').waitFor();
		const jumpSelect = mobilePage.getByLabel('Jump to settings section');
		await jumpSelect.waitFor({ state: 'visible' });
		await jumpSelect.selectOption('settings-group-openai-router');
		const mobileOpenaiToggle = mobilePage.locator(
			'#settings-group-openai-router button[aria-expanded]'
		);
		assert.equal(
			await mobileOpenaiToggle.getAttribute('aria-expanded'),
			'true',
			'Mobile Settings jump-bar must expand the selected section'
		);
		await assertNoHorizontalOverflow(mobilePage, 'mobile 390x844 /system (settings)');

		assert.deepEqual(mobilePageErrors, [], `mobile page errors: ${mobilePageErrors.join('; ')}`);
	} finally {
		await mobileContext.close();
	}
}

try {
	await main();
	console.log('Aurora browser smoke test passed');
} catch (error) {
	console.error(error);
	process.exitCode = 1;
} finally {
	await browser?.close().catch(() => {});
	if (server) {
		const exited = new Promise((resolve) => {
			if (server.exitCode !== null || server.signalCode) resolve(true);
			else server.once('exit', () => resolve(true));
		});
		server.kill('SIGTERM');
		const stopped = await Promise.race([
			exited,
			new Promise((resolve) => setTimeout(() => resolve(false), 1000))
		]);
		if (!stopped) {
			server.kill('SIGKILL');
			await Promise.race([
				exited,
				new Promise((resolve) => setTimeout(() => resolve(false), 1000))
			]);
		}
	}
	rmSync(dataDir, { recursive: true, force: true });
}
