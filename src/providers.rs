//! Built-in official API providers. Endpoints follow 9router's registry (MIT, decolua and contributors).
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Format {
    Openai,
    Claude,
    Gemini,
}

#[derive(Clone, Debug, Serialize)]
pub struct Provider {
    pub id: String,
    pub format: Format,
    /// Full chat URL. For Gemini: the `.../models` base.
    pub url: String,
    pub no_auth: bool,
    /// Accepts `stream_options.include_usage`.
    pub stream_usage: bool,
    pub models: Vec<String>,
}

impl Provider {
    pub fn embeddings_url(&self) -> Option<String> {
        (self.format == Format::Openai && self.url.ends_with("/chat/completions"))
            .then(|| self.url.replace("/chat/completions", "/embeddings"))
    }
}

type Row = (&'static str, Format, &'static str, bool, &'static [&'static str]);

const BUILTIN: &[Row] = &[
    ("openai", Format::Openai, "https://api.openai.com/v1/chat/completions", true, &["gpt-5.5", "gpt-6.3-astra"]),
    ("anthropic", Format::Claude, "https://api.anthropic.com/v1/messages", false, &["claude-sonnet-4-20250514", "claude-opus-4-20250514"]),
    ("gemini", Format::Gemini, "https://generativelanguage.googleapis.com/v1beta/models", false, &["gemini-4-argon", "gemini-4-neon"]),
    ("openrouter", Format::Openai, "https://openrouter.ai/api/v1/chat/completions", true, &[]),
    ("groq", Format::Openai, "https://api.groq.com/openai/v1/chat/completions", true, &["llama-3.3-70b-versatile", "openai/gpt-oss-120b"]),
    ("mistral", Format::Openai, "https://api.mistral.ai/v1/chat/completions", false, &["mistral-large-latest", "codestral-latest"]),
    ("deepseek", Format::Openai, "https://api.deepseek.com/chat/completions", true, &["deepseek-v4-pro", "deepseek-v4-flash"]),
    ("cerebras", Format::Openai, "https://api.cerebras.ai/v1/chat/completions", false, &["gpt-oss-120b", "llama-3.3-70b"]),
    ("together", Format::Openai, "https://api.together.xyz/v1/chat/completions", false, &["meta-llama/Llama-3.3-70B-Instruct-Turbo"]),
    ("nvidia", Format::Openai, "https://integrate.api.nvidia.com/v1/chat/completions", false, &[]),
    ("siliconflow", Format::Openai, "https://api.siliconflow.com/v1/chat/completions", false, &["deepseek-ai/DeepSeek-V3.2"]),
    ("fireworks", Format::Openai, "https://api.fireworks.ai/inference/v1/chat/completions", false, &[]),
    ("xai", Format::Openai, "https://api.x.ai/v1/chat/completions", true, &["grok-4"]),
    ("sambanova", Format::Openai, "https://api.sambanova.ai/v1/chat/completions", false, &[]),
    ("chutes", Format::Openai, "https://llm.chutes.ai/v1/chat/completions", false, &[]),
    ("nebius", Format::Openai, "https://api.studio.nebius.ai/v1/chat/completions", false, &["meta-llama/Llama-3.3-70B-Instruct"]),
    ("llm7", Format::Openai, "https://api.llm7.io/v1/chat/completions", false, &[]),
    ("cohere", Format::Openai, "https://api.cohere.ai/v1/chat/completions", false, &["command-a-03-2025"]),
    ("kilo-gateway", Format::Openai, "https://api.kilo.ai/api/gateway/chat/completions", false, &["kilo-auto/free"]),
    ("vercel-ai-gateway", Format::Openai, "https://ai-gateway.vercel.sh/v1/chat/completions", false, &[]),
    ("perplexity", Format::Openai, "https://api.perplexity.ai/chat/completions", false, &["sonar-pro", "sonar"]),
    ("venice", Format::Openai, "https://api.venice.ai/api/v1/chat/completions", false, &["llama-3.3-70b"]),
    ("nous", Format::Openai, "https://inference-api.nousresearch.com/v1/chat/completions", false, &[]),
    ("tokenrouter", Format::Openai, "https://api.tokenrouter.com/v1/chat/completions", false, &["moonshotai/kimi-k3-free", "z-ai/glm-5.3-free"]),
    ("tokenharbor", Format::Openai, "https://tokenharbor.ai/v1/chat/completions", false, &["deepseek-v4.1-flash:free"]),
    ("dahl", Format::Openai, "https://inference.dahl.global/v1/chat/completions", false, &["zai-org/GLM-5.3-Flash"]),
    ("bai", Format::Openai, "https://api.b.ai/v1/chat/completions", false, &[]),
    ("agnes", Format::Openai, "https://apihub.agnes-ai.com/v1/chat/completions", false, &["agnes-2.5-flash", "agnes-3.0-flash"]),
    ("bazaarlink", Format::Openai, "https://bazaarlink.ai/api/v1/chat/completions", false, &["auto:free"]),
    ("blackbox", Format::Openai, "https://api.blackbox.ai/v1/chat/completions", false, &["blackboxai/openai/gpt-5.5"]),
    ("deeprelay", Format::Openai, "https://api.deeprelay.ai/v1/chat/completions", false, &["deepseek-v4.1-flash"]),
    ("featherless", Format::Openai, "https://api.featherless.ai/v1/chat/completions", false, &["zai-org/GLM-5.2"]),
    ("hyperbolic", Format::Openai, "https://api.hyperbolic.xyz/v1/chat/completions", false, &["deepseek-ai/DeepSeek-V3"]),
    ("morph", Format::Openai, "https://api.morphllm.com/v1/chat/completions", false, &["morph-v3-large", "morph-v3-fast"]),
    ("poolside", Format::Openai, "https://inference.poolside.ai/v1/chat/completions", false, &["poolside/laguna-s-2.1"]),
    ("synthetic", Format::Openai, "https://api.synthetic.new/openai/v1/chat/completions", false, &["hf:zai-org/GLM-5.3"]),
    ("volcengine-ark", Format::Openai, "https://ark.cn-beijing.volces.com/api/coding/v3/chat/completions", false, &["doubao-seed-2.1-pro"]),
    ("alicode-intl", Format::Openai, "https://coding-intl.dashscope.aliyuncs.com/v1/chat/completions", false, &["qwen3.5-plus"]),
    ("byteplus", Format::Openai, "https://ark.ap-southeast.bytepluses.com/api/coding/v3/chat/completions", false, &["seed-2-0-pro-260328"]),
    ("sensenova", Format::Openai, "https://token.sensenova.cn/v1/chat/completions", false, &["sensenova-6.8-flash"]),
    ("minimax", Format::Claude, "https://api.minimax.io/anthropic/v1/messages", false, &["MiniMax-M2.5"]),
    // Anonymous tier: needs no key, rate limited by the provider.
    ("pollinations", Format::Openai, "https://text.pollinations.ai/openai", false, &["openai-fast"]),
    ("ollama", Format::Openai, "http://localhost:11434/v1/chat/completions", false, &[]),
    ("requesty", Format::Openai, "https://router.requesty.ai/v1/chat/completions", false, &[]),
    ("zai", Format::Openai, "https://api.z.ai/api/paas/v4/chat/completions", false, &[]),
    ("deepinfra", Format::Openai, "https://api.deepinfra.com/v1/openai/chat/completions", false, &[]),
    ("huggingface", Format::Openai, "https://router.huggingface.co/v1/chat/completions", false, &[]),
    ("ollama-cloud", Format::Openai, "https://ollama.com/v1/chat/completions", false, &[]),
    ("opencode-zen", Format::Openai, "https://opencode.ai/zen/v1/chat/completions", false, &[]),
    ("moonshot", Format::Openai, "https://api.moonshot.ai/v1/chat/completions", false, &[]),
    ("alibaba-intl", Format::Openai, "https://dashscope-intl.aliyuncs.com/compatible-mode/v1/chat/completions", false, &[]),
    ("qianfan", Format::Openai, "https://qianfan.baidubce.com/v2/chat/completions", false, &[]),
    ("novita", Format::Openai, "https://api.novita.ai/openai/v1/chat/completions", false, &[]),
    ("inference-net", Format::Openai, "https://api.inference.net/v1/chat/completions", false, &[]),
    ("upstage", Format::Openai, "https://api.upstage.ai/v1/chat/completions", false, &[]),
    ("ai21", Format::Openai, "https://api.ai21.com/studio/v1/chat/completions", false, &[]),
    ("stepfun", Format::Openai, "https://api.stepfun.ai/v1/chat/completions", false, &[]),
    ("scaleway", Format::Openai, "https://api.scaleway.ai/v1/chat/completions", false, &[]),
    ("friendli", Format::Openai, "https://api.friendli.ai/serverless/v1/chat/completions", false, &[]),
    ("nscale", Format::Openai, "https://inference.api.nscale.com/v1/chat/completions", false, &[]),
    ("parasail", Format::Openai, "https://api.parasail.io/v1/chat/completions", false, &[]),
    ("aimlapi", Format::Openai, "https://api.aimlapi.com/v1/chat/completions", false, &[]),
    ("reka", Format::Openai, "https://api.reka.ai/v1/chat/completions", false, &[]),
    ("writer", Format::Openai, "https://api.writer.com/v1/chat/completions", false, &[]),
    ("arliai", Format::Openai, "https://api.arliai.com/v1/chat/completions", false, &[]),
    ("lmstudio", Format::Openai, "http://localhost:1234/v1/chat/completions", false, &[]),
];

pub fn builtin() -> Vec<Provider> {
    BUILTIN
        .iter()
        .map(|(id, format, url, stream_usage, models)| Provider {
            id: id.to_string(),
            format: *format,
            url: url.to_string(),
            no_auth: matches!(*id, "ollama" | "lmstudio" | "pollinations" | "kilo-gateway"),
            stream_usage: *stream_usage,
            models: models.iter().map(|m| m.to_string()).collect(),
        })
        .collect()
}
