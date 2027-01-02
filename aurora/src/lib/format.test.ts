import assert from 'node:assert/strict';
import test from 'node:test';
import {
	classifyModelModalities,
	formatAgentTooltip,
	formatCliVersion,
	isClusterCorePath,
	isValidHfCoreRef
} from './format.ts';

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

	// Dedicated ASR core (Fun-ASR-Nano-2512: audio -> text)
	const asr = classifyModelModalities({
		id: 'Fun-ASR-Nano-2512',
		modality: 'audio->text',
		input_modalities: ['audio'],
		output_modalities: ['text']
	});
	assert.equal(asr.acceptsAudio, true);
	assert.equal(asr.isDedicatedAsr, true);
	assert.equal(asr.servesChatText, false);
	assert.equal(asr.servesAudioTranscription, true);
	assert.equal(asr.isAudioDiffusion, false);
	assert.equal(asr.isPureDiffusion, false);

	// Hybrid chat + vision + audio-input core (Gemma 4 E2B: text+image+audio -> text)
	const hybridAudio = classifyModelModalities({
		id: 'gemma-4-e2b',
		modality: 'text+image+audio->text',
		input_modalities: ['text', 'image', 'audio'],
		output_modalities: ['text']
	});
	assert.equal(hybridAudio.acceptsImage, true);
	assert.equal(hybridAudio.acceptsAudio, true);
	assert.equal(hybridAudio.isDedicatedAsr, false);
	assert.equal(hybridAudio.servesChatText, true);
	assert.equal(hybridAudio.servesAudioTranscription, true);
	assert.equal(hybridAudio.isAudioDiffusion, false);

	// Standalone zero-KV audio diffusion core (text -> audio with steps)
	const audioDiff = classifyModelModalities({
		id: 'ace-step-audio',
		modality: 'text->audio',
		input_modalities: ['text'],
		output_modalities: ['audio'],
		steps: { default: 8, min: 1, max: 32 }
	});
	assert.equal(audioDiff.producesAudioSpeech, true);
	assert.equal(audioDiff.producesText, false);
	assert.equal(audioDiff.isAudioDiffusion, true);
	assert.equal(audioDiff.isDedicatedAsr, false);
	assert.equal(audioDiff.servesChatText, false);
	assert.equal(audioDiff.isPureDiffusion, false);
	assert.equal(tts.isAudioDiffusion, false);
});

test('isValidHfCoreRef and isClusterCorePath match Uplink core ref validation', () => {
	// Valid HF core references
	for (const valid of [
		'local-inference-lab/Qwen3.8-235B-FLARE',
		'local-inference-lab/Qwen3.8-235B-FLARE@gb10',
		'local-inference-lab/Qwen3.8-235B-FLARE@refs/pr/1',
		'_org/_repo.v1@main',
		'  org/repo@v1.0_rc-1  '
	]) {
		assert.equal(isValidHfCoreRef(valid), true, `expected valid HF ref: ${valid}`);
		assert.equal(isClusterCorePath(valid), false, `expected non-cluster path: ${valid}`);
	}

	// Valid cluster-local and <node>:/path core paths
	for (const validPath of [
		'/home/operator/hyperflare/flare-cores/Qwen3.8-235B-FLARE',
		'/mnt/models/core/model.safetensors',
		'spark-0:/mnt/models/core',
		'spark_1.local:/home/operator/cores/model@v1'
	]) {
		assert.equal(isClusterCorePath(validPath), true, `expected valid cluster path: ${validPath}`);
		assert.equal(isValidHfCoreRef(validPath), false, `expected non-HF ref: ${validPath}`);
	}

	// Invalid refs rejected by BOTH validators
	const invalid = [
		'',
		'   ',
		'./my-core',
		'../foo',
		'org/..',
		'org/.hidden',
		'.hidden/repo',
		'-org/repo',
		'org/-repo',
		'org/repo@a..b',
		'org/repo@-rev',
		'org/repo@/rev',
		'org/repo@rev/',
		'org/repo@a//b',
		'org/repo@',
		'org/repo@a@b',
		'a/b/c',
		'https://huggingface.co/org/repo',
		'http://192.0.2.10/org/repo',
		'file:///mnt/models/core',
		'file://localhost/mnt/models/core',
		'//unc/share/core',
		'spark-0://mnt/models/core',
		'-spark-0:/mnt/models/core',
		'/mnt/models/../etc/passwd',
		'spark-0:/mnt/models/../etc/passwd',
		'org/repo extra',
		'org/repo\n--flag',
		'a'.repeat(257),
		`org/repo@${'a'.repeat(129)}`
	];
	for (const bad of invalid) {
		assert.equal(
			isValidHfCoreRef(bad),
			false,
			`expected HF validator reject: ${JSON.stringify(bad)}`
		);
		assert.equal(
			isClusterCorePath(bad),
			false,
			`expected cluster path validator reject: ${JSON.stringify(bad)}`
		);
	}
});
