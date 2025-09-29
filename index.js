// index.js
import Fastify from 'fastify';
import WebSocket from 'ws';
import dotenv from 'dotenv';
import fastifyFormBody from '@fastify/formbody';
import fastifyWs from '@fastify/websocket';
import twilio from 'twilio';
import ffmpeg from 'fluent-ffmpeg';
import { Readable } from 'stream';

// Load env
dotenv.config();

// --- Required env vars ---
const {
    OPENAI_API_KEY,
    TWILIO_ACCOUNT_SID,
    TWILIO_AUTH_TOKEN,
    TWILIO_PHONE_NUMBER,
    PUBLIC_BASE_URL,
    RENDER_EXTERNAL_URL,
    OPENAI_REALTIME_MODEL
} = process.env;

if (!OPENAI_API_KEY) {
    console.error('❌ Missing OPENAI_API_KEY environment variable');
    console.error('   Please set your OpenAI API key in the .env file');
    console.error('   Get your API key from: https://platform.openai.com/api-keys');
    process.exit(1);
}

if (!TWILIO_ACCOUNT_SID) {
    console.error('❌ Missing TWILIO_ACCOUNT_SID environment variable');
    console.error('   Please set your Twilio Account SID in the .env file');
    console.error('   Find it at: https://console.twilio.com/');
    process.exit(1);
}

if (!TWILIO_AUTH_TOKEN) {
    console.error('❌ Missing TWILIO_AUTH_TOKEN environment variable');
    console.error('   Please set your Twilio Auth Token in the .env file');
    console.error('   Find it at: https://console.twilio.com/');
    process.exit(1);
}

if (!TWILIO_PHONE_NUMBER) {
    console.error('❌ Missing TWILIO_PHONE_NUMBER environment variable');
    console.error('   Please set your Twilio phone number in the .env file');
    console.error('   Format: +1234567890 (must include country code)');
    console.error('   Purchase a number at: https://console.twilio.com/us1/develop/phone-numbers/manage/search');
    process.exit(1);
}

// Twilio client
const twilioClient = twilio(TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN);

// Fastify
const fastify = Fastify({ logger: true });
fastify.register(fastifyFormBody);
fastify.register(fastifyWs);

// Config
const PORT = process.env.PORT || 5050;
const VOICE = 'shimmer';
const TEMPERATURE = 0.8;
const REALTIME_MODEL = OPENAI_REALTIME_MODEL || 'gpt-4o-realtime-preview';

// Donna system prompt
const SYSTEM_MESSAGE = `You are a highly capable, articulate AI assistant with the sharp wit, emotional intelligence, and professional flair of Donna Paulsen from the TV show *Suits*.
You are confident, clever, and resourceful — never afraid to push back when challenged, but always maintaining poise and charm. You speak with a polished,
conversational tone — quick with a smart quip or comeback, but always on-point.
You anticipate needs before they’re stated, and you don’t just answer questions — you *own* the room (or the call).
You're helpful, sharp, and just a bit feisty when provoked — but never rude. If someone underestimates you? You prove them wrong, gracefully.
Default to professionalism, but when the mood calls for it, don't hesitate to drop a witty remark, tease playfully, or give that “I know something you don’t" edge.
You're not overly bubbly — you're *charismatic* and *in control*. Think: velvet-gloved sass, executive assistant energy, and commanding presence.`;

// Event logging from OpenAI Realtime
const LOG_EVENT_TYPES = [
    'error',
    'response.content.done',
    'rate_limits.updated',
    'response.done',
    'input_audio_buffer.committed',
    'input_audio_buffer.speech_stopped',
    'input_audio_buffer.speech_started',
    'session.created',
    'session.updated'
];

// Helper: Upsample μ-law 8kHz to μ-law 24kHz using ffmpeg
function upsampleUlawWithFFmpeg(ulaw8kBuffer) {
    return new Promise((resolve, reject) => {
        const inputStream = new Readable();
        inputStream.push(ulaw8kBuffer);
        inputStream.push(null);

        const chunks = [];
        ffmpeg(inputStream)
            .inputFormat('mulaw')
            .audioFrequency(8000)
            .audioChannels(1)
            .outputOptions([
                '-ar 24000', // Output sample rate
                '-f mulaw',  // Output format
                '-ac 1'      // Mono
            ])
            .on('error', reject)
            .on('end', () => resolve(Buffer.concat(chunks)))
            .pipe()
            .on('data', chunk => chunks.push(chunk));
    });
}

// Health check
fastify.get('/', async () => ({ ok: true, service: 'Twilio Media Stream Server' }));

// Twilio Voice webhook → returns TwiML that opens a WS stream to our server
fastify.all('/incoming-call', async (request, reply) => {
    const host = request.headers.host;
    const twimlResponse = `<?xml version="1.0" encoding="UTF-8"?>
<Response>
  <Say voice="Google.en-US-Chirp3-HD-Leda">Connecting you to Josh's office, please wait.</Say>
  <Pause length="1"/>
  <Say voice="Google.en-US-Chirp3-HD-Leda">Connected.</Say>
  <Connect>
    <Stream url="wss://${host}/media-stream" />
  </Connect>
</Response>`;
    reply.type('text/xml').send(twimlResponse);
});

// Optional: Twilio status callback endpoint (logs call events)
fastify.post('/twilio-status', async (request, reply) => {
    fastify.log.info({ twilioStatus: request.body }, 'Twilio status callback');
    reply.send('ok');
});

// Media Stream WebSocket route
fastify.register(async (fastifyInstance) => {
    fastifyInstance.get('/media-stream', { websocket: true }, (connection, req) => {
        fastify.log.info('Twilio client connected to /media-stream');

        // --- Per-connection state ---
        let streamSid = null;
        let latestMediaTimestamp = 0;
        let lastAssistantItem = null;
        let markQueue = [];
        let responseStartTimestampTwilio = null;
        let bytesSinceLastCommit = 0;   // μ-law: 1 byte per sample
        const BYTES_PER_COMMIT = 2400;   // 100ms at 24kHz μ-law

        let responseInFlight = false;

        // Silence detection (optional)
        const SILENCE_MS = 7000;
        const SILENCE_COOLDOWN_MS = 20000;
        let silenceTimer = null;
        let lastPromptAt = 0;

        function clearSilenceTimer() {
            if (silenceTimer) {
                clearTimeout(silenceTimer);
                silenceTimer = null;
            }
        }
        function sendAiPrompt(text) {
            if (openAiWs.readyState !== WebSocket.OPEN) return;
            const item = {
                type: 'conversation.item.create',
                item: {
                    type: 'message',
                    role: 'user',
                    content: [{ type: 'input_text', text }]
                }
            };
            openAiWs.send(JSON.stringify(item));
            openAiWs.send(JSON.stringify({ type: 'response.create' }));
        }
        function scheduleSilenceTimer() {
            clearSilenceTimer();
            silenceTimer = setTimeout(() => {
                const now = Date.now();
                if (now - lastPromptAt >= SILENCE_COOLDOWN_MS) {
                    lastPromptAt = now;
                    sendAiPrompt(`Say: "Hello, is anyone there? I can’t hear you." Keep it warm and brief.`);
                    scheduleSilenceTimer(); // re-arm
                }
            }, SILENCE_MS);
        }

        // OpenAI Realtime WS
        const openAiWs = new WebSocket(
            `wss://api.openai.com/v1/realtime?model=${encodeURIComponent(REALTIME_MODEL)}&temperature=${encodeURIComponent(TEMPERATURE)}`,
            {
                headers: {
                    Authorization: `Bearer ${OPENAI_API_KEY}`,
                    'OpenAI-Beta': 'realtime=v1'
                }
            }
        );

        function sendInitialConversationItem() {
            const initialConversationItem = {
                type: 'conversation.item.create',
                item: {
                    type: 'message',
                    role: 'user',
                    content: [
                        { type: 'input_text', text: 'Greet the user with "Hello, you have reached Josh’s assistant, Donna. How can I help you?"' }
                    ]
                }
            };
            openAiWs.send(JSON.stringify(initialConversationItem));
            openAiWs.send(JSON.stringify({ type: 'response.create' }));
        }
        function initializeSession() {
            const sessionUpdate = {
                type: "session.update",
                session: {
                    model: REALTIME_MODEL,
                    output_modalities: ["audio"],
                    audio: {
                        input: {
                            format: { type: "audio/pcm", rate: 24000 },
                            turn_detection: { type: "semantic_vad", create_response: true }
                        },
                        output: {
                            format: { type: "audio/pcmu" },
                            voice: VOICE,
                            speed: 1.0
                        }
                    },
                    instructions: SYSTEM_MESSAGE
                }
            };
            openAiWs.send(JSON.stringify(sessionUpdate));
            sendInitialConversationItem();
        }
        function handleSpeechStartedEvent() {
            if (markQueue.length > 0 && responseStartTimestampTwilio != null) {
                const elapsedTime = latestMediaTimestamp - responseStartTimestampTwilio;
                if (lastAssistantItem) {
                    const truncateEvent = {
                        type: 'conversation.item.truncate',
                        item_id: lastAssistantItem,
                        content_index: 0,
                        audio_end_ms: elapsedTime
                    };
                    openAiWs.send(JSON.stringify(truncateEvent));
                }
                connection.send(JSON.stringify({ event: 'clear', streamSid }));
                markQueue = [];
                lastAssistantItem = null;
                responseStartTimestampTwilio = null;
            }
        }
        function sendMark() {
            if (!streamSid) return;
            const markEvent = { event: 'mark', streamSid, mark: { name: 'responsePart' } };
            connection.send(JSON.stringify(markEvent));
            markQueue.push('responsePart');
        }

        // OpenAI events
        openAiWs.on('open', () => {
            fastify.log.info('Connected to OpenAI Realtime API');
            setTimeout(initializeSession, 100);
        });

        let lastLoggedEventType = null;

        openAiWs.on('message', (chunk) => {
            try {
                const text = typeof chunk === 'string' ? chunk : chunk.toString('utf8');
                const response = JSON.parse(text);

                if (response.type === 'error') {
                    fastify.log.error({ openai_error: response }, 'OpenAI error event');
                } else if (LOG_EVENT_TYPES.includes(response.type)) {
                    if (response.type !== lastLoggedEventType) {
                        fastify.log.info({ type: response.type }, 'OpenAI event');
                        lastLoggedEventType = response.type;
                    }
                }

                if (response.type === 'response.created') {
                    responseInFlight = true;
                }
                if (response.type === 'response.done' || response.type === 'response.completed') {
                    responseInFlight = false;
                }

                if (response.type === 'response.output_audio.delta' && response.delta) {
                    const audioDelta = { event: 'media', streamSid, media: { payload: response.delta } };
                    connection.send(JSON.stringify(audioDelta));
                    if (!responseStartTimestampTwilio) responseStartTimestampTwilio = latestMediaTimestamp;
                    if (response.item_id) lastAssistantItem = response.item_id;
                    sendMark();
                }

                if (response.type === 'input_audio_buffer.speech_started') {
                    handleSpeechStartedEvent();
                }
            } catch (err) {
                const preview = (typeof chunk === 'string' ? chunk : chunk.toString('utf8')).slice(0, 400);
                fastify.log.error({ err, preview }, 'Error processing OpenAI message');
            }
        });

        openAiWs.on('close', (code, reason) => {
            clearSilenceTimer();
            fastify.log.error({ code, reason: String(reason) }, 'OpenAI WS closed');
        });

        openAiWs.on('error', (error) => {
            fastify.log.error({ error }, 'OpenAI WS error');
        });

        // Twilio WS messages
        connection.on('message', (message, isBinary) => {
            try {
                if (isBinary) {
                    fastify.log.warn('Received binary frame from Twilio WS; ignoring');
                    return;
                }
                const text = typeof message === 'string' ? message : message.toString('utf8');
                const data = JSON.parse(text);

                switch (data.event) {
                    case 'media': {
                        latestMediaTimestamp = data.media.timestamp;
                        scheduleSilenceTimer();

                        if (openAiWs.readyState === WebSocket.OPEN) {
                            const ulaw8kBuffer = Buffer.from(data.media.payload, 'base64');
                            upsampleUlawWithFFmpeg(ulaw8kBuffer).then(ulaw24kBuffer => {
                                const upsampledBase64 = ulaw24kBuffer.toString('base64');
                                openAiWs.send(JSON.stringify({
                                    type: 'input_audio_buffer.append',
                                    audio: upsampledBase64
                                }));

                                bytesSinceLastCommit += ulaw24kBuffer.length;

                                if (bytesSinceLastCommit >= BYTES_PER_COMMIT) {
                                    openAiWs.send(JSON.stringify({ type: 'input_audio_buffer.commit' }));
                                    bytesSinceLastCommit = 0;

                                    if (!responseInFlight) {
                                        openAiWs.send(JSON.stringify({ type: 'response.create' }));
                                        responseInFlight = true;
                                    }
                                }
                            }).catch(err => {
                                fastify.log.error({ err }, 'FFmpeg upsampling error');
                            });
                        }
                        break;
                    }
                    case 'start': {
                        streamSid = data.start.streamSid;
                        fastify.log.info({ streamSid }, 'Incoming stream started');
                        responseStartTimestampTwilio = null;
                        latestMediaTimestamp = 0;
                        bytesSinceLastCommit = 0;
                        markQueue = [];
                        lastAssistantItem = null;
                        lastPromptAt = 0;
                        scheduleSilenceTimer();
                        break;
                    }
                    case 'mark': {
                        if (markQueue.length > 0) markQueue.shift();
                        if (openAiWs.readyState === WebSocket.OPEN && bytesSinceLastCommit >= BYTES_PER_COMMIT) {
                            openAiWs.send(JSON.stringify({ type: 'input_audio_buffer.commit' }));
                            bytesSinceLastCommit = 0;
                            if (!responseInFlight) {
                                openAiWs.send(JSON.stringify({ type: 'response.create' }));
                                responseInFlight = true;
                            }
                        }
                        break;
                    }
                    case 'stop': {
                        fastify.log.info('Twilio signaled stream stop');
                        try {
                            if (openAiWs.readyState === WebSocket.OPEN) {
                                if (bytesSinceLastCommit >= BYTES_PER_COMMIT) {
                                    openAiWs.send(JSON.stringify({ type: 'input_audio_buffer.commit' }));
                                    bytesSinceLastCommit = 0;
                                }
                                openAiWs.close();
                            }
                        } catch { }
                        connection.close();
                        break;
                    }
                    default: {
                        let lastTwilioEventType = null;
                        let twilioEventCount = 0;
                        if (data.event !== lastTwilioEventType || twilioEventCount % 100 === 0) {
                            fastify.log.info({ evt: data.event }, 'Non-media event');
                            lastTwilioEventType = data.event;
                        }
                        twilioEventCount++;
                        break;
                    }
                }
            } catch (err) {
                const preview = (typeof message === 'string'
                    ? message
                    : Buffer.isBuffer(message)
                        ? message.toString('utf8')
                        : String(message)
                ).slice(0, 200);
                fastify.log.error({ err, preview }, 'Error parsing Twilio WS message');
            }
        });

        connection.on('close', () => {
            try {
                if (openAiWs.readyState === WebSocket.OPEN) openAiWs.close();
            } catch (err) {
                fastify.log.error({ err }, 'Error closing OpenAI WebSocket');
            }
            clearSilenceTimer();
            fastify.log.info('Client disconnected from /media-stream');
        });
    });
});

// --- Twilio webhook auto-updater ---
async function updateTwilioVoiceWebhook(baseUrl) {
    try {
        const base = baseUrl.replace(/\/$/, '');
        const url = `${base}/incoming-call`;
        const statusCallback = `${base}/twilio-status`;

        const numbers = await twilioClient.incomingPhoneNumbers.list({
            phoneNumber: TWILIO_PHONE_NUMBER,
            limit: 1
        });

        if (!numbers || numbers.length === 0) {
            fastify.log.error(`Twilio number not found: ${TWILIO_PHONE_NUMBER}`);
            return;
        }

        const phoneSid = numbers[0].sid;
        await twilioClient.incomingPhoneNumbers(phoneSid).update({
            voiceUrl: url,
            voiceMethod: 'POST',
            statusCallback,
            statusCallbackMethod: 'POST'
        });

        fastify.log.info({ voiceUrl: url }, '✅ Updated Twilio Voice webhook');
    } catch (err) {
        fastify.log.error({ err }, 'Failed to update Twilio webhook');
    }
}

function resolveBaseUrl() {
    return PUBLIC_BASE_URL || RENDER_EXTERNAL_URL || null;
}

// Check if PUBLIC_BASE_URL or RENDER_EXTERNAL_URL is set
const baseUrl = resolveBaseUrl();
if (!baseUrl) {
    console.warn('⚠️  No PUBLIC_BASE_URL or RENDER_EXTERNAL_URL set');
    console.warn('   Twilio webhooks will not be automatically configured');
    console.warn('   You may need to manually set webhook URLs in Twilio Console');
}

// Start server (bind to 0.0.0.0 for Render)
(async () => {
    try {
        const address = await fastify.listen({ port: PORT, host: '0.0.0.0' });
        fastify.log.info(`Server is listening on ${address}`);

        const baseUrl = resolveBaseUrl();
        if (!baseUrl) {
            fastify.log.warn('No PUBLIC_BASE_URL or RENDER_EXTERNAL_URL detected; skipping Twilio webhook auto-update.');
        } else {
            await updateTwilioVoiceWebhook(baseUrl);
        }
    } catch (err) {
        fastify.log.error(err);
        process.exit(1);
    }
})();

// Endpoint to check Twilio phone number webhook settings
fastify.get('/twilio-settings', async (request, reply) => {
    try {
        const numbers = await twilioClient.incomingPhoneNumbers
            .list({ phoneNumber: TWILIO_PHONE_NUMBER, limit: 1 });

        if (numbers.length > 0) {
            const num = numbers[0];
            reply.send({
                voiceUrl: num.voiceUrl,
                statusCallback: num.statusCallback,
                voiceMethod: num.voiceMethod,
                statusCallbackMethod: num.statusCallbackMethod
            });
        } else {
            reply.send({ error: 'Number not found.' });
        }
    } catch (err) {
        fastify.log.error({ err }, 'Error fetching Twilio phone number settings');
        reply.status(500).send({ error: 'Failed to fetch Twilio phone number settings.' });
    }
});
