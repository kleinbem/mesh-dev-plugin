//! Host-managed `[[models]]` (`provider = "mesh-dev"`) support via Mesh-LLM's
//! `model_assets.v1` contract.

use std::collections::BTreeSet;
use std::path::PathBuf;

use anyhow::{Context, Result, anyhow, bail};
use mesh_llm_plugin::PluginContext;
use mesh_llm_plugin::models::{
    AssetPlan, ManagedModelConfig, ModelLifecycle, configured_models_from_env,
};
use serde::{Deserialize, Serialize};

const SUPPORTED_OPTIONS: &[&str] = &["file", "files", "alias"];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManagedModelPlan {
    pub configured_model: String,
    pub advertised_id: String,
    pub asset_plan: AssetPlan,
    pub lifecycle: ModelLifecycle,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PreparedManagedModel {
    pub advertised_id: String,
    pub configured_model: String,
    pub repo: String,
    pub revision: String,
    pub files: Vec<(String, PathBuf)>,
}

/// Reads `MESH_LLM_PLUGIN_MODELS` (if present) and validates every entry into an `AssetPlan`.
pub fn load_managed_model_plans() -> Result<Vec<ManagedModelPlan>> {
    let configs = configured_models_from_env()?;
    build_managed_model_plans(&configs)
}

/// Validates host-supplied `ManagedModelConfig` entries into `ManagedModelPlan`s.
pub fn build_managed_model_plans(configs: &[ManagedModelConfig]) -> Result<Vec<ManagedModelPlan>> {
    let mut plans = Vec::with_capacity(configs.len());
    let mut seen_ids = BTreeSet::new();

    for config in configs {
        let plan = plan_managed_model(config)?;
        if !seen_ids.insert(plan.advertised_id.clone()) {
            bail!(
                "duplicate managed model ID '{}'; set distinct [models.options].alias values",
                plan.advertised_id
            );
        }
        plans.push(plan);
    }

    Ok(plans)
}

fn plan_managed_model(config: &ManagedModelConfig) -> Result<ManagedModelPlan> {
    for key in config.options.keys() {
        if !SUPPORTED_OPTIONS.contains(&key.as_str()) {
            bail!(
                "managed model '{}': unsupported option '{key}' (supported: {})",
                config.model,
                SUPPORTED_OPTIONS.join(", ")
            );
        }
    }

    let opt_file = optional_non_empty_str(config, "file")?;
    let opt_files = optional_non_empty_str_list(config, "files")?;
    if opt_file.is_some() && opt_files.is_some() {
        bail!(
            "managed model '{}': options.file and options.files cannot both be set",
            config.model
        );
    }
    let opt_alias = optional_non_empty_str(config, "alias")?;

    let files = if let Some(explicit_files) = opt_files {
        explicit_files
    } else if let Some(file) = opt_file {
        vec![file]
    } else if !config.variant.trim().is_empty() {
        vec![config.variant.trim().to_string()]
    } else {
        bail!(
            "managed model '{}': specify a filename via variant or [models.options].file / files",
            config.model
        );
    };

    let (model_repo, model_rev) = config
        .model
        .rsplit_once('@')
        .map_or((config.model.as_str(), None), |(repo, rev)| {
            (repo, Some(rev))
        });
    let repo = config
        .source
        .repo
        .as_deref()
        .unwrap_or(model_repo)
        .trim()
        .to_string();
    let revision = config
        .source
        .revision
        .as_deref()
        .or(model_rev)
        .unwrap_or("main")
        .trim()
        .to_string();

    let asset_plan = AssetPlan {
        model: config.model.clone(),
        repo,
        revision,
        files,
    };
    asset_plan
        .validate()
        .with_context(|| format!("invalid asset plan for managed model '{}'", config.model))?;

    let advertised_id = opt_alias.unwrap_or_else(|| config.model.clone());

    Ok(ManagedModelPlan {
        configured_model: config.model.clone(),
        advertised_id,
        asset_plan,
        lifecycle: config.lifecycle.clone(),
    })
}

fn optional_non_empty_str(config: &ManagedModelConfig, key: &str) -> Result<Option<String>> {
    let Some(value) = config.options.get(key) else {
        return Ok(None);
    };
    let raw = value.as_str().ok_or_else(|| {
        anyhow!(
            "managed model '{}': options.{key} must be a string",
            config.model
        )
    })?;
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!(
            "managed model '{}': options.{key} must not be empty",
            config.model
        );
    }
    Ok(Some(trimmed.to_string()))
}

fn optional_non_empty_str_list(
    config: &ManagedModelConfig,
    key: &str,
) -> Result<Option<Vec<String>>> {
    let Some(value) = config.options.get(key) else {
        return Ok(None);
    };
    let arr = value.as_array().ok_or_else(|| {
        anyhow!(
            "managed model '{}': options.{key} must be an array of strings",
            config.model
        )
    })?;
    if arr.is_empty() {
        bail!(
            "managed model '{}': options.{key} must not be empty",
            config.model
        );
    }
    let mut out = Vec::with_capacity(arr.len());
    for entry in arr {
        let s = entry.as_str().ok_or_else(|| {
            anyhow!(
                "managed model '{}': options.{key} entries must be strings",
                config.model
            )
        })?;
        let trimmed = s.trim();
        if trimmed.is_empty() {
            bail!(
                "managed model '{}': options.{key} entries must not be empty",
                config.model
            );
        }
        out.push(trimmed.to_string());
    }
    Ok(Some(out))
}

/// Calls `context.prepare_model_assets` for every planned managed model and verifies
/// the returned files exist on disk.
pub async fn prepare_managed_models(
    context: &PluginContext<'static>,
    plans: &[ManagedModelPlan],
) -> Result<Vec<PreparedManagedModel>> {
    let mut prepared = Vec::with_capacity(plans.len());
    for plan in plans {
        let assets = context
            .prepare_model_assets(&plan.asset_plan)
            .await
            .with_context(|| {
                format!(
                    "prepare host-managed model '{}' ({}@{})",
                    plan.configured_model, plan.asset_plan.repo, plan.asset_plan.revision
                )
            })?;

        let mut resolved_files = Vec::with_capacity(plan.asset_plan.files.len());
        for req_file in &plan.asset_plan.files {
            let path = assets.files.get(req_file).cloned().with_context(|| {
                format!(
                    "host asset response for '{}' omitted requested file '{req_file}'",
                    plan.configured_model
                )
            })?;
            if !path.is_file() {
                bail!(
                    "host asset file '{req_file}' for '{}' does not exist at {}",
                    plan.configured_model,
                    path.display()
                );
            }
            resolved_files.push((req_file.clone(), path));
        }

        prepared.push(PreparedManagedModel {
            advertised_id: plan.advertised_id.clone(),
            configured_model: plan.configured_model.clone(),
            repo: plan.asset_plan.repo.clone(),
            revision: plan.asset_plan.revision.clone(),
            files: resolved_files,
        });
    }
    Ok(prepared)
}

#[cfg(test)]
mod tests {
    use super::*;
    use mesh_llm_plugin::models::ModelSource;

    #[test]
    fn builds_and_validates_managed_model_plans() {
        let cfg = ManagedModelConfig {
            model: "local/test-fixture".into(),
            provider: "mesh-dev".into(),
            variant: "fixture.gguf".into(),
            source: ModelSource {
                repo: None,
                revision: None,
                local_dir: Some(PathBuf::from("/tmp/fixture")),
            },
            options: [(
                String::from("alias"),
                toml::Value::String("dev/managed-fixture".into()),
            )]
            .into_iter()
            .collect(),
            lifecycle: ModelLifecycle::default(),
            request_defaults: Default::default(),
        };
        let plans = build_managed_model_plans(&[cfg]).expect("valid plan");
        assert_eq!(plans.len(), 1);
        assert_eq!(plans[0].advertised_id, "dev/managed-fixture");
        assert_eq!(plans[0].asset_plan.files, vec!["fixture.gguf"]);
    }

    #[test]
    fn rejects_duplicate_aliases_and_unknown_options() {
        let base = ManagedModelConfig {
            model: "org/repo".into(),
            provider: "mesh-dev".into(),
            variant: "a.gguf".into(),
            source: ModelSource::default(),
            options: Default::default(),
            lifecycle: ModelLifecycle::default(),
            request_defaults: Default::default(),
        };
        let err = build_managed_model_plans(&[base.clone(), base]).expect_err("duplicate");
        assert!(err.to_string().contains("duplicate managed model ID"));

        let mut bad_opt = ManagedModelConfig {
            model: "org/repo".into(),
            provider: "mesh-dev".into(),
            variant: "a.gguf".into(),
            source: ModelSource::default(),
            options: [(String::from("bogus"), toml::Value::Integer(1))]
                .into_iter()
                .collect(),
            lifecycle: ModelLifecycle::default(),
            request_defaults: Default::default(),
        };
        let err = build_managed_model_plans(&[bad_opt.clone()]).expect_err("unknown option");
        assert!(err.to_string().contains("unsupported option 'bogus'"));
        bad_opt.options.clear();
        assert!(build_managed_model_plans(&[bad_opt]).is_ok());
    }
}
