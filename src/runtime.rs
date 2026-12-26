//! Runtime adapters (1.3): turn "serve this model with that runtime" into a
//! service. An adapter knows a runtime's command line, how it takes a port,
//! and how to ask it whether it is ready. It never installs the runtime:
//! the worker must have it on its `PATH`. A 1.3 worker tags itself with each
//! runtime it finds there (see [`crate::hardware`]), and a model service
//! requires that tag, so its replicas only go where the server can start.
//!
//! 1.3 has llama.cpp (`llama-server`). vLLM and MLX are planned
//! for a later release.

use std::path::Path;

use crate::protocol::{HealthCheck, Probe, ServiceSpec};

/// A model server runtime.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Runtime {
    /// llama.cpp's `llama-server`: GGUF models, CPU, CUDA, Metal, Vulkan.
    LlamaCpp,
}

impl std::str::FromStr for Runtime {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, String> {
        match s {
            "llama.cpp" | "llamacpp" | "llama-cpp" => Ok(Runtime::LlamaCpp),
            "vllm" | "mlx" => Err(format!(
                "runtime {s} is planned for a later release; use llama.cpp"
            )),
            _ => Err(format!("unknown runtime {s:?} (supported: llama.cpp)")),
        }
    }
}

/// What an adapter produces: the replica command, the model file to ship
/// (`PATH:DEST`, as for `--input`) and the service settings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelService {
    pub command: String,
    pub input: String,
    pub service: ServiceSpec,
    /// Worker tag the replicas need (the runtime must be installed there).
    pub require_tag: Option<String>,
}

/// Seconds a model server gets to load before failed health checks count.
pub const MODEL_START_PERIOD_SECS: u64 = 900;

/// Builds the service for `runtime` serving the model at `model`, with
/// `extra` appended to the server's arguments.
pub fn model_service(
    runtime: Runtime,
    model: &Path,
    extra: &[String],
) -> Result<ModelService, String> {
    let name = model
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| format!("not a model file: {}", model.display()))?;
    match runtime {
        Runtime::LlamaCpp => {
            if !name.to_ascii_lowercase().ends_with(".gguf") {
                return Err(format!("llama.cpp serves .gguf files, not {name}"));
            }
            // A fixed name in the workspace: the command never contains a
            // user-chosen file name, so it needs no shell quoting.
            let mut command = "llama-server -m model.gguf --host 0.0.0.0 --port {port}".to_string();
            for a in extra {
                command.push(' ');
                command.push_str(a);
            }
            Ok(ModelService {
                command,
                input: format!("{}:model.gguf", model.display()),
                service: ServiceSpec {
                    port: true,
                    health: Some(HealthCheck {
                        // 503 while loading, 200 once the model is ready.
                        probe: Probe::Http {
                            path: "/health".into(),
                        },
                        interval_secs: 5,
                        timeout_secs: 3,
                        failure_threshold: 3,
                        start_period_secs: MODEL_START_PERIOD_SECS,
                    }),
                    max_backoff_secs: 300,
                },
                require_tag: Some(crate::hardware::TAG_LLAMA_CPP.into()),
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn llama_cpp_service() {
        let s = model_service(
            "llama.cpp".parse().unwrap(),
            Path::new("/m/Qwen 7B.Q4.gguf"),
            &["-c".into(), "8192".into()],
        )
        .unwrap();
        assert_eq!(
            s.command,
            "llama-server -m model.gguf --host 0.0.0.0 --port {port} -c 8192"
        );
        assert_eq!(s.input, "/m/Qwen 7B.Q4.gguf:model.gguf");
        assert!(s.service.port);
        assert_eq!(s.require_tag.as_deref(), Some("llama.cpp"));
        assert!(model_service(Runtime::LlamaCpp, Path::new("x.bin"), &[]).is_err());
        assert!("vllm"
            .parse::<Runtime>()
            .unwrap_err()
            .contains("later release"));
    }
}
