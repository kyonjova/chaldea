export function createInitialSettingsValues(): Record<string, unknown> {
	return {
		listen: '0.0.0.0:7575',
		cluster: 'sparks-demo',
		public_host: '192.0.2.10',
		start_timeout_seconds: 1800,
		'openai.enabled': true,
		'openai.require_auth': true,
		'openai.active_model_alias': 'active',
		'openai.max_body_bytes': 33554432,
		'notify.ntfy_url': 'http://192.0.2.10:8080/chaldea',
		'notify.token': 'mock-notify-token',
		'notify.on_start_failure': true,
		'openai.hotswap.enabled': true,
		'openai.hotswap.include_saved_groups': true,
		'openai.hotswap.allowed_groups': ['ds41f', 'glm53f'],
		'openai.hotswap.exclude_groups': [],
		'openai.hotswap.model_map': { active: 'ds41f' },
		'openai.hotswap.drain_timeout_seconds': 30,
		'openai.hotswap.swap_timeout_seconds': 180,
		'openai.hotswap.max_waiters': 16,
		'openai.hotswap.idle_unload_minutes': 30,
		'openai.hotswap.idle_unload_action': 'stop',
		'openai.hotswap.idle_unload_sleep_level': 'auto',
		'openai.hotswap.max_loaded_groups': 0,
		'quiet_hours.enabled': false,
		'quiet_hours.start_time': '02:00',
		'quiet_hours.end_time': '08:00',
		'quiet_hours.resume_mode': 'none',
		'ups.enabled': false,
		'ups.host': '192.0.2.50',
		'ups.port': 3493,
		'ups.ups_name': 'cyberpower',
		'catalog.models_dir': '/mnt/models',
		'catalog.hf_program': 'hf',
		'catalog.recipes': [
			{
				name: 'main',
				repo: 'local-inference-lab/hyperflare-recipes',
				branch: 'main',
				local_path: null,
				baseline: true
			},
			{
				name: 'diffusion',
				repo: 'local-inference-lab/hyperflare-diffusion-recipes',
				branch: 'main',
				local_path: null,
				baseline: true
			}
		],
		'catalog.cores': [
			{ name: 'local-inference-lab', org: 'local-inference-lab', repo: null },
			{ name: 'jmni-labs', org: 'JMNI-Labs', repo: null }
		],
		'ssh.enabled': false,
		'ssh.nodes': { 'spark-1': 'spark-1-fabric' },
		'retention.audit_retention_days': 90,
		'retention.log_max_bytes': 10485760
	};
}

export function buildSettingsView(settingsValues: Record<string, unknown>) {
	const value = (key: string) => settingsValues[key];
	const field = (
		key: string,
		label: string,
		help: string,
		kind:
			| 'bool'
			| 'int'
			| 'string'
			| 'optional_string'
			| 'string_list'
			| 'string_map'
			| 'enum'
			| 'secret'
			| 'table_list',
		extra: Record<string, unknown> = {}
	) => ({
		key,
		label,
		help,
		kind,
		value: kind === 'secret' ? null : value(key),
		configured: true,
		...(kind === 'secret' ? { secret: true, write_only: true } : {}),
		...extra
	});
	return {
		settings_path: '/home/operator/.config/chaldea/uplink.toml',
		warnings: [],
		restart_required: true,
		groups: [
			{
				name: 'General',
				fields: [
					field('listen', 'API listen address', 'Address and port for the Uplink control/API listener.', 'string', {
						format: 'socket_addr'
					}),
					field('cluster', 'Orbit cluster', 'Optional cluster name passed to flare orbit.', 'optional_string'),
					field('public_host', 'Public host', 'Optional host shown in served model URLs.', 'optional_string'),
					field('start_timeout_seconds', 'Start timeout (s)', 'Maximum time for a group start operation.', 'int', {
						min: 10,
						max: 3600
					})
				]
			},
			{
				name: 'Notifications',
				fields: [
					field('notify.ntfy_url', 'ntfy topic URL', 'Write-only ntfy target URL.', 'secret', {
						format: 'url'
					}),
					field('notify.token', 'ntfy bearer token', 'Write-only ntfy access token.', 'secret'),
					field('notify.on_start_failure', 'On start failure', 'Alert when a start or switch operation fails.', 'bool')
				]
			},
			{
				name: 'OpenAI Router',
				fields: [
					field('openai.enabled', 'Enable OpenAI router', 'Expose the dedicated /v1 inference listener.', 'bool'),
					field('openai.require_auth', 'Require bearer auth', 'Require an inference API key on /v1/* routes.', 'bool'),
					field('openai.active_model_alias', 'Active model alias', 'Optional virtual model name for the currently serving model.', 'optional_string'),
					field('openai.max_body_bytes', 'Max request body (bytes)', 'Maximum incoming inference request body size.', 'int', {
						min: 1024,
						max: 1073741824
					})
				]
			},
			{
				name: 'Hotswap & Idle',
				fields: [
					field('openai.hotswap.enabled', 'Enable hotswap', 'Allow on-demand loading of dormant saved groups.', 'bool'),
					field('openai.hotswap.include_saved_groups', 'Auto-include saved groups', 'Expose every saved group except exclude_groups.', 'bool'),
					field('openai.hotswap.allowed_groups', 'Allowed groups', 'Saved group names eligible for hotswap.', 'string_list'),
					field('openai.hotswap.exclude_groups', 'Excluded groups', 'Groups excluded from hotswap and idle auto-unload.', 'string_list'),
					field('openai.hotswap.model_map', 'Model alias map', 'Requested model ID to saved Orbit group name.', 'string_map'),
					field('openai.hotswap.drain_timeout_seconds', 'Drain timeout (s)', 'Seconds to wait for busy groups to drain.', 'int', {
						min: 0,
						max: 1800
					}),
					field('openai.hotswap.swap_timeout_seconds', 'Swap timeout (s)', 'Maximum caller wait for a cold swap.', 'int', {
						min: 10,
						max: 1800
					}),
					field('openai.hotswap.max_waiters', 'Max coalesced waiters', 'Maximum callers queued behind a swap.', 'int', {
						min: 1,
						max: 1024
					}),
					field('openai.hotswap.idle_unload_minutes', 'Idle unload (minutes)', 'Zero disables idle auto-unload.', 'int', {
						min: 0,
						max: 10080
					}),
					field('openai.hotswap.idle_unload_action', 'Idle unload action', 'Stop the group or put it into Helios GPU sleep.', 'enum', {
						options: ['stop', 'sleep']
					}),
					field('openai.hotswap.idle_unload_sleep_level', 'Idle sleep level', 'Auto resolves per node memory type.', 'enum', {
						options: ['auto', '1', '2']
					}),
					field('openai.hotswap.max_loaded_groups', 'Max loaded groups', 'Zero means unlimited.', 'int', {
						min: 0,
						max: 256
					})
				]
			},
			{
				name: 'Catalog',
				fields: [
					field('catalog.models_dir', 'Models directory', 'Absolute local models directory.', 'string', {
						format: 'absolute_path'
					}),
					field('catalog.hf_program', 'hf executable', 'Path or name of the Hugging Face CLI helper.', 'string'),
					field(
						'catalog.recipes',
						'Recipe sources',
						'Recipe repositories or local checkouts. Baseline sources (default: first source or `main`) define the diff baseline for fork entries.',
						'table_list',
						{
							max_items: 64,
							columns: [
								{
									key: 'name',
									label: 'Name',
									help: 'Short badge label; must be unique (for example main or fork).',
									kind: 'text',
									required: true,
									default: null
								},
								{
									key: 'repo',
									label: 'GitHub repo',
									help: 'owner/repo (or repository URL); leave empty when local_path is set.',
									kind: 'optional_text',
									required: false,
									default: null
								},
								{
									key: 'branch',
									label: 'Branch',
									help: 'Git branch or tag to read.',
									kind: 'text',
									required: true,
									default: 'main'
								},
								{
									key: 'local_path',
									label: 'Local path',
									help: 'Optional local checkout path; skips GitHub fetch when set.',
									kind: 'optional_text',
									required: false,
									default: null
								},
								{
									key: 'baseline',
									label: 'Baseline',
									help: 'auto uses the first source or name main; true/false forces the diff baseline role.',
									kind: 'tri_state_bool',
									required: false,
									default: null
								}
							]
						}
					),
					field(
						'catalog.cores',
						'Core sources',
						'Hugging Face orgs or explicit `owner/repo` entries scanned for `*-FLARE` cores.',
						'table_list',
						{
							max_items: 64,
							columns: [
								{
									key: 'name',
									label: 'Name',
									help: 'Short badge label; must be unique.',
									kind: 'text',
									required: true,
									default: null
								},
								{
									key: 'org',
									label: 'Hugging Face org',
									help: 'Org/author scanned for *-FLARE repositories.',
									kind: 'optional_text',
									required: false,
									default: null
								},
								{
									key: 'repo',
									label: 'Explicit HF repo',
									help: 'owner/repo included directly; leave empty when org is set.',
									kind: 'optional_text',
									required: false,
									default: null
								}
							]
						}
					)
				]
			},
			{
				name: 'SSH Telemetry',
				fields: [
					field('ssh.enabled', 'Enable SSH telemetry', 'Collect supplemental peer telemetry over SSH.', 'bool'),
					field('ssh.nodes', 'SSH nodes', 'Orbit node name to SSH destination map.', 'string_map')
				]
			},
			{
				name: 'Quiet Hours',
				fields: [
					field('quiet_hours.enabled', 'Enable Quiet Hours', 'Unload inference groups during the quiet window.', 'bool'),
					field('quiet_hours.start_time', 'Start time', 'Local 24-hour HH:MM start time.', 'string', { format: 'hhmm' }),
					field('quiet_hours.end_time', 'End time', 'Local 24-hour HH:MM end time.', 'string', { format: 'hhmm' }),
					field('quiet_hours.resume_mode', 'Resume mode', 'What to restart when the quiet window ends.', 'enum', {
						options: ['none', 'last_running', 'saved_groups']
					})
				]
			},
			{
				name: 'UPS',
				fields: [
					field('ups.enabled', 'Enable UPS protection', 'Poll NUT upsd and unload on battery power.', 'bool'),
					field('ups.host', 'NUT host', 'Hostname or IP of the NUT upsd server.', 'string'),
					field('ups.port', 'NUT port', 'TCP port of the NUT upsd server.', 'int', { min: 1, max: 65535 }),
					field('ups.ups_name', 'UPS device name', 'Device name defined in ups.conf.', 'string', { format: 'ups_name' })
				]
			},
			{
				name: 'Retention',
				fields: [
					field('retention.audit_retention_days', 'Audit retention (days)', 'Zero keeps archives by size/count only.', 'int', {
						min: 0,
						max: 3650
					}),
					field('retention.log_max_bytes', 'Uplink log max bytes', 'Rotate detached uplink.log at this size.', 'int', {
						min: 65536,
						max: 1073741824
					})
				]
			}
		]
	};
}
