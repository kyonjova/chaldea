import assert from 'node:assert/strict';
import test from 'node:test';
import { classifyModelModalities, formatAgentTooltip, formatCliVersion } from './format.ts';

test('formatCliVersion trims and normalizes leading v prefix', () => {
	assert.equal(formatCliVersion(null), null);
	assert.equal(formatCliVersion(undefined), null);
	assert.equal(formatCliVersion('   '), null);
	assert.equal(formatCliVersion('0.7.11'), 'v0.7.11');
	assert.equal(formatCliVersion('v0.7.11'), 'v0.7.11');
	assert.equal(formatCliVersion(' V0.7.11 '), 'V0.7.11');
});

test('formatAgentTooltip renders structured Orbit agent metadata', () => {
	assert.equal(formatAgentTooltip(null), '');
	assert.equal(formatAgentTooltip(undefined), '');

	const full = formatAgentTooltip({
		cli_version: '0.7.11',
		os: 'linux',
		arch: 'aarch64',
		roce_transport: true,
		self_update: true,
		instance_id: 'inst-abc'
	});
	assert.equal(
		full,
		[
			'Orbit CLI: 0.7.11',
			'Platform: linux/aarch64',
			'RoCE transport: enabled',
			'Self-update: supported',
			'Instance ID: inst-abc'
		].join('\n')
	);

	const minimal = formatAgentTooltip({
		roce_transport: false,
		self_update: false
	});
	assert.equal(
		minimal,
		['RoCE transport: disabled', 'Self-update: unsupported (pre-v0.8.0)'].join('\n')
	);
});

test('classifyModelModalities classifies text, vision, diffusion, video, TTS, omni, and encode models', () => {
	// Missing metadata defaults to plain text LLM
	const fallback = classifyModelModalities(null);
	assert.equal(fallback.producesText, true);
	assert.equal(fallback.isPureDiffusion, false);
	assert.equal(fallback.isEncode, false);

	// Multimodal VLM via modality string fallback
	const vlm = classifyModelModalities({
		id: 'qwen-vl',
		modality: 'text + image + video -> text'
	});
	assert.equal(vlm.acceptsImage, true);
	assert.equal(vlm.acceptsVideo, true);
	assert.equal(vlm.producesText, true);
	assert.equal(vlm.isPureDiffusion, false);
	assert.equal(vlm.isEncode, false);

	// Pure image diffusion
	const imgDiff = classifyModelModalities({
		id: 'flux',
		input_modalities: ['text', 'image'],
		output_modalities: ['image']
	});
	assert.equal(imgDiff.producesImage, true);
	assert.equal(imgDiff.producesText, false);
	assert.equal(imgDiff.isPureDiffusion, true);
	assert.equal(imgDiff.isPureVideo, false);
	assert.equal(imgDiff.isOmni, false);

	// Pure video diffusion with audio variant
	const vidDiff = classifyModelModalities({
		id: 'ltx-video',
		output_modalities: ['video'],
		video_variants: [
			{
				size: '1280x720',
				width: 1280,
				height: 720,
				frames: 121,
				fps: 24,
				seconds: '5',
				has_audio: true
			}
		]
	});
	assert.equal(vidDiff.isPureVideo, true);
	assert.equal(vidDiff.isPureDiffusion, true);
	assert.equal(vidDiff.producesAudio, true);
	assert.equal(vidDiff.producesAudioSpeech, false);

	// Audio-speech TTS model (audio output without image/video)
	const tts = classifyModelModalities({
		id: 'qwen-tts',
		input_modalities: ['text'],
		output_modalities: ['audio']
	});
	assert.equal(tts.producesAudio, true);
	assert.equal(tts.producesAudioSpeech, true);
	assert.equal(tts.isPureDiffusion, false);

	// Omni model (text + image output)
	const omni = classifyModelModalities({
		id: 'omni-model',
		output_modalities: ['text', 'image']
	});
	assert.equal(omni.isOmni, true);
	assert.equal(omni.isPureDiffusion, false);

	// Zero-KV ENCODE embedding core (embedding_dim)
	const embed = classifyModelModalities({
		id: 'qwen3-embed',
		embedding_dim: 4096
	});
	assert.equal(embed.servesEmbeddings, true);
	assert.equal(embed.servesRerank, false);
	assert.equal(embed.producesText, false);
	assert.equal(embed.isEncode, true);

	// Zero-KV ENCODE rerank core (score_dim)
	const rerank = classifyModelModalities({
		id: 'qwen3-rerank',
		score_dim: 1
	});
	assert.equal(rerank.servesEmbeddings, false);
	assert.equal(rerank.servesRerank, true);
	assert.equal(rerank.producesText, false);
	assert.equal(rerank.isEncode, true);
});
