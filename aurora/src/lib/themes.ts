export type Rgb = [number, number, number];

export interface ThemeDef {
	name: string;
	label: string;
	desc: string;
	bg: string;
	surface: string;
	surfaceAlt: string;
	border: string;
	muted: string;
	subtext: string;
	text: string;
	accent: string;
	ok: string;
	cyan: string;
	blue: string;
	violet: string;
	amber: string;
	coral: string;
	crimson: string;
	swatches: [string, string, string, string];
	usage: [number, Rgb][];
	temp: [number, Rgb][];
}

export const DEFAULT_THEME = 'amber';

export const THEMES: ThemeDef[] = [
	{
		name: 'amber',
		label: 'Amber',
		desc: 'Avionics flight-deck charcoal with warm amber-gold, ivory & cool ice',
		bg: '#13110f',
		surface: '#24211c',
		surfaceAlt: '#322d26',
		border: '#645a4c',
		muted: '#9c9080',
		subtext: '#ccc0ae',
		text: '#f6eee0',
		accent: '#f8b83e',
		ok: '#7cd4e2',
		cyan: '#6ecaee',
		blue: '#84c4f0',
		violet: '#e8a272',
		amber: '#f8b83e',
		coral: '#f27a5c',
		crimson: '#ee4e56',
		swatches: ['#f8b83e', '#f29854', '#f6d488', '#7cd4e2'],
		usage: [
			[0.0, [124, 212, 226]],
			[0.35, [236, 206, 138]],
			[0.62, [248, 184, 62]],
			[0.8, [242, 128, 82]],
			[0.92, [240, 96, 90]],
			[1.0, [238, 68, 84]]
		],
		temp: [
			[0.0, [110, 202, 238]],
			[0.35, [158, 216, 218]],
			[0.62, [236, 206, 138]],
			[0.76, [248, 184, 62]],
			[0.9, [242, 122, 92]],
			[1.0, [238, 68, 84]]
		]
	},
	{
		name: 'midnight',
		label: 'Midnight',
		desc: 'Deep cobalt-slate glass with ice-cyan, violet & gold',
		bg: '#0e1320',
		surface: '#192238',
		surfaceAlt: '#243150',
		border: '#42547a',
		muted: '#8092b6',
		subtext: '#b0c4e6',
		text: '#e6f4ff',
		accent: '#38d9f5',
		ok: '#5eead4',
		cyan: '#38bdf8',
		blue: '#6ca8ff',
		violet: '#a78bfa',
		amber: '#fbbf24',
		coral: '#fb7185',
		crimson: '#f43f5e',
		swatches: ['#60a5fa', '#8a94ff', '#ae8cfc', '#38d9f5'],
		usage: [
			[0.0, [94, 234, 212]],
			[0.32, [56, 200, 248]],
			[0.58, [118, 160, 255]],
			[0.76, [251, 191, 36]],
			[0.9, [251, 113, 133]],
			[1.0, [244, 63, 94]]
		],
		temp: [
			[0.0, [56, 189, 248]],
			[0.35, [94, 234, 212]],
			[0.62, [168, 212, 255]],
			[0.76, [251, 191, 36]],
			[0.9, [251, 113, 133]],
			[1.0, [244, 63, 94]]
		]
	},
	{
		name: 'obsidian',
		label: 'Obsidian',
		desc: 'Neutral carbon-graphite glass with silver, ice-cyan & amber',
		bg: '#111318',
		surface: '#1f232b',
		surfaceAlt: '#2c313c',
		border: '#525866',
		muted: '#8c94a4',
		subtext: '#bcc4d2',
		text: '#eef2f8',
		accent: '#56d8f0',
		ok: '#5eead4',
		cyan: '#60c4f8',
		blue: '#80b2ff',
		violet: '#b49cfc',
		amber: '#fac444',
		coral: '#fa7688',
		crimson: '#f44460',
		swatches: ['#80b2ff', '#a4a4ff', '#c09cfc', '#56d8f0'],
		usage: [
			[0.0, [108, 228, 214]],
			[0.35, [86, 202, 245]],
			[0.6, [148, 172, 255]],
			[0.78, [250, 196, 68]],
			[0.9, [250, 118, 136]],
			[1.0, [244, 68, 96]]
		],
		temp: [
			[0.0, [96, 196, 248]],
			[0.35, [108, 228, 214]],
			[0.62, [192, 210, 232]],
			[0.76, [250, 196, 68]],
			[0.9, [250, 118, 136]],
			[1.0, [244, 68, 96]]
		]
	},
	{
		name: 'tokyo',
		label: 'Tokyo Night',
		desc: 'Tokyo Night violet-indigo glass with neon magenta, hyper-blue & teal',
		bg: '#161622',
		surface: '#262a42',
		surfaceAlt: '#383e60',
		border: '#565f89',
		muted: '#8a94c2',
		subtext: '#b6c0e8',
		text: '#d4e0ff',
		accent: '#d282ff',
		ok: '#73daca',
		cyan: '#2ac3de',
		blue: '#7aa2f7',
		violet: '#d282ff',
		amber: '#ff9e64',
		coral: '#f7768e',
		crimson: '#ff4c78',
		swatches: ['#d282ff', '#bb9af7', '#7aa2f7', '#73daca'],
		usage: [
			[0.0, [115, 218, 202]],
			[0.32, [125, 207, 255]],
			[0.58, [187, 154, 247]],
			[0.76, [255, 158, 100]],
			[0.9, [247, 118, 142]],
			[1.0, [255, 76, 120]]
		],
		temp: [
			[0.0, [125, 207, 255]],
			[0.35, [115, 218, 202]],
			[0.62, [187, 154, 247]],
			[0.76, [255, 158, 100]],
			[0.9, [247, 118, 142]],
			[1.0, [255, 76, 120]]
		]
	},
	{
		name: 'synthwave',
		label: 'Synthwave',
		desc: 'Outrun plum-violet glass with hot neon magenta, laser cyan & sunset gold',
		bg: '#180e24',
		surface: '#2c1942',
		surfaceAlt: '#40245e',
		border: '#704894',
		muted: '#a884ca',
		subtext: '#d4b8ee',
		text: '#f8eaff',
		accent: '#ff5cd6',
		ok: '#00f5d4',
		cyan: '#00e0ff',
		blue: '#8ea8ff',
		violet: '#ff5cd6',
		amber: '#ffc638',
		coral: '#ff6692',
		crimson: '#ff2e6c',
		swatches: ['#ff5cd6', '#d474ff', '#38eeff', '#00f5d4'],
		usage: [
			[0.0, [0, 245, 212]],
			[0.32, [56, 238, 255]],
			[0.58, [255, 92, 214]],
			[0.76, [255, 198, 56]],
			[0.9, [255, 102, 146]],
			[1.0, [255, 46, 108]]
		],
		temp: [
			[0.0, [56, 238, 255]],
			[0.35, [0, 245, 212]],
			[0.62, [212, 146, 255]],
			[0.76, [255, 198, 56]],
			[0.9, [255, 102, 146]],
			[1.0, [255, 46, 108]]
		]
	},
	{
		name: 'jade',
		label: 'Jade',
		desc: 'Deep emerald-pine glass with luminous jade, seafoam & warm gold',
		bg: '#0b1715',
		surface: '#152925',
		surfaceAlt: '#1f3c36',
		border: '#38665c',
		muted: '#76a498',
		subtext: '#a8d4c6',
		text: '#e4faf2',
		accent: '#4aeea6',
		ok: '#4aeea6',
		cyan: '#56d8ee',
		blue: '#7ad6ec',
		violet: '#a6ee8e',
		amber: '#fbc438',
		coral: '#fb7e76',
		crimson: '#f4485e',
		swatches: ['#4aeea6', '#5ef2d4', '#56d8ee', '#a6ee8e'],
		usage: [
			[0.0, [74, 238, 166]],
			[0.32, [94, 242, 212]],
			[0.58, [166, 238, 142]],
			[0.76, [251, 196, 56]],
			[0.9, [251, 126, 118]],
			[1.0, [244, 72, 94]]
		],
		temp: [
			[0.0, [86, 216, 238]],
			[0.35, [94, 242, 212]],
			[0.62, [166, 238, 142]],
			[0.76, [251, 196, 56]],
			[0.9, [251, 126, 118]],
			[1.0, [244, 72, 94]]
		]
	},
	{
		name: 'nord',
		label: 'Nord',
		desc: 'Arctic polar-slate glass with frost cyan, glacier blue & aurora hues',
		bg: '#1c212c',
		surface: '#2a3140',
		surfaceAlt: '#374052',
		border: '#4e586e',
		muted: '#8896ae',
		subtext: '#b8c4d8',
		text: '#e8ecf4',
		accent: '#88c0d0',
		ok: '#8fbcbb',
		cyan: '#88c0d0',
		blue: '#81a1c1',
		violet: '#b48ead',
		amber: '#ebcb8b',
		coral: '#d08770',
		crimson: '#bf616a',
		swatches: ['#81a1c1', '#9a98b8', '#b48ead', '#88c0d0'],
		usage: [
			[0.0, [143, 188, 187]],
			[0.32, [136, 192, 208]],
			[0.58, [129, 161, 193]],
			[0.76, [235, 203, 139]],
			[0.9, [208, 135, 112]],
			[1.0, [191, 97, 106]]
		],
		temp: [
			[0.0, [136, 192, 208]],
			[0.35, [143, 188, 187]],
			[0.62, [182, 194, 212]],
			[0.76, [235, 203, 139]],
			[0.9, [208, 135, 112]],
			[1.0, [191, 97, 106]]
		]
	},
	{
		name: 'catppuccin',
		label: 'Catppuccin',
		desc: 'Catppuccin Mocha velvet glass with sapphire, lavender, mauve & peach',
		bg: '#161623',
		surface: '#26273a',
		surfaceAlt: '#34364e',
		border: '#5a5e76',
		muted: '#969cb8',
		subtext: '#bec6e2',
		text: '#d0daf6',
		accent: '#cba6f7',
		ok: '#94e2d5',
		cyan: '#74c7ec',
		blue: '#89b4fa',
		violet: '#cba6f7',
		amber: '#f9e2af',
		coral: '#fab387',
		crimson: '#f38ba8',
		swatches: ['#89b4fa', '#b4befe', '#cba6f7', '#89dceb'],
		usage: [
			[0.0, [148, 226, 213]],
			[0.32, [116, 199, 236]],
			[0.58, [180, 190, 254]],
			[0.76, [249, 226, 175]],
			[0.9, [250, 179, 135]],
			[1.0, [243, 139, 168]]
		],
		temp: [
			[0.0, [116, 199, 236]],
			[0.35, [148, 226, 213]],
			[0.62, [186, 194, 222]],
			[0.76, [249, 226, 175]],
			[0.9, [250, 179, 135]],
			[1.0, [243, 139, 168]]
		]
	},
	{
		name: 'cyberpunk',
		label: 'Cyberpunk',
		desc: 'Night City OLED-black glass with cyber yellow, neon pink, cyan & acid green',
		bg: '#09090d',
		surface: '#121319',
		surfaceAlt: '#1c1e28',
		border: '#4a4e60',
		muted: '#8a90a8',
		subtext: '#c4cadc',
		text: '#f6f8ff',
		accent: '#fcee0a',
		ok: '#00ff9f',
		cyan: '#00f0ff',
		blue: '#40c4ff',
		violet: '#ff2a6d',
		amber: '#fcee0a',
		coral: '#ff6b35',
		crimson: '#ff204e',
		swatches: ['#fcee0a', '#ff2a6d', '#05d9e8', '#00ff9f'],
		usage: [
			[0.0, [0, 255, 159]],
			[0.3, [5, 217, 232]],
			[0.58, [252, 238, 10]],
			[0.78, [255, 107, 53]],
			[0.9, [255, 42, 109]],
			[1.0, [255, 32, 78]]
		],
		temp: [
			[0.0, [5, 217, 232]],
			[0.35, [0, 255, 159]],
			[0.6, [252, 238, 10]],
			[0.78, [255, 107, 53]],
			[0.9, [255, 42, 109]],
			[1.0, [255, 32, 78]]
		]
	}
];

export function getTheme(name: string): ThemeDef {
	return THEMES.find((t) => t.name === name) ?? THEMES[0];
}

function sampleRamp(stops: [number, Rgb][], frac: number): string {
	const t = Math.max(0, Math.min(1, frac));
	for (let i = 1; i < stops.length; i++) {
		const [t0, c0] = stops[i - 1];
		const [t1, c1] = stops[i];
		if (t <= t1) {
			const f = t1 > t0 ? (t - t0) / (t1 - t0) : 0;
			const r = Math.round(c0[0] + (c1[0] - c0[0]) * f);
			const g = Math.round(c0[1] + (c1[1] - c0[1]) * f);
			const b = Math.round(c0[2] + (c1[2] - c0[2]) * f);
			return `rgb(${r}, ${g}, ${b})`;
		}
	}
	const last = stops[stops.length - 1][1];
	return `rgb(${last[0]}, ${last[1]}, ${last[2]})`;
}

export function rampUsage(theme: ThemeDef, pct: number): string {
	return sampleRamp(theme.usage, pct / 100);
}

export function rampTemp(theme: ThemeDef, celsius: number): string {
	return sampleRamp(theme.temp, (celsius - 35) / 55);
}
