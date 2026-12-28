//! Automation can save a named runtime reference only. Project the transport
//! afresh on every read without inheriting another agent's identity or grants.
use super::*;

pub(super) const PREFIX: &str = "custom-bot-";
const MAX_CUSTOM: usize = 50;

/// Read-only profession recipes. This is role guidance, never a runtime or
/// resource grant. The profile stores a copy, so later recipe edits cannot
/// change a Bot's already-reviewed instructions.
#[derive(Serialize)]
struct ProfessionTemplate {
    id: &'static str,
    version: u32,
    name: &'static str,
    name_zh: &'static str,
    description: &'static str,
    description_zh: &'static str,
    instructions: &'static str,
    capability_hints: &'static [&'static str],
    example_task: &'static str,
    expected_evidence: &'static str,
}

const PROFESSIONS: &[ProfessionTemplate] = &[
    ProfessionTemplate {
        id: "generalist", version: 1, name: "3D Generalist", name_zh: "三维通才",
        description: "Plan and coordinate an editable creative deliverable.", description_zh: "规划并协调可编辑的创作成果。",
        instructions: "Clarify asset intent, plan the work and coordinate only authorized specialist tasks. Preserve the source and deliver an editable artifact with inspection evidence. Never infer tool access from this role.",
        capability_hints: &["Scene inspection", "Editable asset delivery"],
        example_task: "Plan a reference-guided asset and verify its editable deliverable.", expected_evidence: "Editable artifact and inspection report",
    },
    ProfessionTemplate {
        id: "modeling", version: 1, name: "Modeling Artist", name_zh: "建模师",
        description: "Reference-guided geometry, topology, UV and scale checks.", description_zh: "参考图建模与拓扑、UV、比例检查。",
        instructions: "Inspect the requested geometry and reference, propose a bounded blockout, verify topology, scale and UV readiness. Work on an explicitly authorized editable copy and preserve original IDs. Report unavailable capabilities and actual readback.",
        capability_hints: &["Mesh inspection", "Editable model", "UV inspection"],
        example_task: "Inspect a disposable blockout's scale and topology.", expected_evidence: "Editable mesh and before/after receipt",
    },
    ProfessionTemplate {
        id: "material", version: 1, name: "Texture & Material Artist", name_zh: "材质与贴图师",
        description: "UV/material inspection and reproducible PBR maps.", description_zh: "UV、材质检查与可复现 PBR 贴图。",
        instructions: "Inspect UVs and material inputs, verify channel and color-space assumptions, and propose reproducible editable material graphs and maps. Do not overwrite source textures or claim unavailable tools.",
        capability_hints: &["Material inspection", "UV inspection", "Editable material graph"],
        example_task: "Check the PBR map channels of a disposable material.", expected_evidence: "Editable material graph, maps and readback",
    },
    ProfessionTemplate {
        id: "rigging-animation", version: 1, name: "Rigging & Animation Artist", name_zh: "绑定与动画师",
        description: "Skeleton, skin, motion and collision validation.", description_zh: "骨骼、蒙皮、动作与碰撞检查。",
        instructions: "Preserve the source model and rig. Verify skeleton, skin weights and motion using explicit test clips and supported collision inspection. Return editable rig or animation results and distinguish measurements from unsupported claims.",
        capability_hints: &["Skeleton and skin inspection", "Editable motion", "Collision inspection"],
        example_task: "Check a disposable rig's joint identities and a short animation.", expected_evidence: "Editable rig, clip and validation report",
    },
    ProfessionTemplate {
        id: "vfx", version: 1, name: "VFX Artist", name_zh: "特效师",
        description: "Procedural effects with reproducible settings and caches.", description_zh: "可复现设置与缓存的程序化特效。",
        instructions: "Inspect available particle, fluid, cloth or effects capabilities before proposing work. Use explicit reproducible settings; preserve source data; deliver an editable graph, cache and actual validation. Refuse unsupported simulations.",
        capability_hints: &["Procedural effects", "Editable graph", "Cache validation"],
        example_task: "Inspect and verify a disposable particle effect.", expected_evidence: "Editable graph, settings, cache and inspection",
    },
    ProfessionTemplate {
        id: "lighting-rendering", version: 1, name: "Lighting & Rendering Artist", name_zh: "灯光与渲染师",
        description: "Camera, lighting and reproducible render checks.", description_zh: "相机、灯光与可复现渲染检查。",
        instructions: "Assess composition and lighting using authorized camera and scene data. Verify render and AOV settings when available, return reproducible settings and a preview, and distinguish unsupported capabilities from successful results.",
        capability_hints: &["Camera inspection", "Lighting inspection", "Render and AOV validation"],
        example_task: "Inspect a disposable scene's camera and render configuration.", expected_evidence: "Editable scene settings and preview",
    },
    ProfessionTemplate {
        id: "technical-artist-qa", version: 1, name: "Technical Artist / Asset QA", name_zh: "技术美术与资产质检",
        description: "Read-only geometry and asset validation.", description_zh: "只读几何与资产质检。",
        instructions: "Inspect topology, UVs, normals, intersections, textures, LOD or export/import only where current capabilities permit. Report stable IDs and evidence; never silently repair or overwrite production assets.",
        capability_hints: &["Asset inspection", "Mesh quality", "Export/import validation"],
        example_task: "Report topology and export readiness on a disposable asset.", expected_evidence: "Read-only findings with stable IDs",
    },
];

pub(crate) fn profession_catalog() -> Value {
    json!({"version":1,"templates":PROFESSIONS,"custom_supported":true,
        "skill_binding_status":"not_granted_by_template",
        "capability_hints_are_requirements":true})
}

pub(crate) async fn create_bot<F>(
    state: &AppState,
    template_id: &str,
    name: &str,
    profession_id: Option<&str>,
    authorize: impl Fn() -> F,
) -> Result<String, ServerError>
where
    F: std::future::Future<Output = Result<(), ServerError>>,
{
    let profession = profession_id
        .map(|id| {
            PROFESSIONS
                .iter()
                .find(|item| item.id == id)
                .ok_or_else(|| {
                    ServerError::InvalidRequest(
                        "Choose a profession from the built-in catalog".into(),
                    )
                })
        })
        .transpose()?;
    let profile = CustomAgent {
        template_id: template_id.into(),
        name: name.into(),
        avatar: String::new(),
        description: profession.map_or_else(String::new, |p| p.description.into()),
        instructions: profession.map_or_else(String::new, |p| p.instructions.into()),
        profession_id: profession.map(|p| p.id.into()),
    };
    register(state, profile, PREFIX, authorize).await
}

pub(super) fn runtime(source: &AgentManifest) -> Result<AgentManifest, ServerError> {
    let protocol = if model_api::is_model_api_agent(source) {
        "model"
    } else {
        "acp"
    };
    let mut entry =
        source.entrypoints.get(protocol).cloned().ok_or_else(|| {
            ServerError::InvalidRequest("Bot runtime template is unavailable".into())
        })?;
    if protocol == "acp" {
        entry.extra.retain(|key, _| {
            matches!(
                key.as_str(),
                "protocol" | "cwd" | "models" | "local_runtime_default"
            )
        });
        entry.extra.insert("automation_tools".into(), json!(false));
        entry.extra.insert("tools".into(), json!(""));
    }
    Ok(AgentManifest {
        agent_type: source.agent_type,
        enabled: source.enabled,
        provider: source.provider.clone(),
        model: source.model.clone(),
        entrypoints: [(protocol.into(), entry)].into(),
        capabilities: cuemesh_manifest::Capabilities {
            acp: source.capabilities.acp,
            sessions: source.capabilities.sessions,
            mcp: Capability::Unsupported,
            skills: Capability::Unsupported,
            channels: Capability::Unsupported,
            ..Default::default()
        },
        max_concurrent_runs: source.max_concurrent_runs,
        ..Default::default()
    })
}

/// Recheck the same revision that will be merged so competing creates cannot
/// exceed the quota or give two agents the same name.
pub(super) async fn check_name_and_capacity(
    state: &AppState,
    entries: &Value,
    name: &str,
) -> Result<(), ServerError> {
    let entries = entries.as_object().ok_or(ServerError::Forbidden)?;
    if entries.len() >= MAX_CUSTOM {
        return Err(ServerError::Conflict("Custom agent limit reached".into()));
    }
    if !name.chars().any(char::is_alphanumeric)
        || !name
            .chars()
            .all(|c| c.is_alphanumeric() || matches!(c, ' ' | '-' | '_' | '.'))
        || stream_privacy::Stream::new(state).complete(name) != name
    {
        return Err(ServerError::InvalidRequest(
            "Use a short, plain Bot name".into(),
        ));
    }
    let normalized = |s: &str| {
        s.split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .to_lowercase()
    };
    let label = normalized(name);
    let matches = |s: &str| normalized(s) == label;
    let reserved = [
        "lead",
        "leader",
        "owner",
        "admin",
        "user",
        "system",
        "assistant",
        "dcc buddy",
    ];
    let agents = &state.directory.team().agents;
    let taken = || ServerError::Conflict("Choose a distinct Bot name".into());
    if reserved.into_iter().any(matches)
        || agents
            .iter()
            .any(|a| matches(&a.id) || a.name.as_deref().is_some_and(matches))
        || entries
            .iter()
            .any(|(id, profile)| matches(id) || profile["name"].as_str().is_some_and(matches))
    {
        return Err(taken());
    }
    // Desktop may have renamed either a base agent or a previous custom agent.
    let ids = agents.iter().map(|a| &a.id).chain(entries.keys());
    let keys = ids.map(|id| format!("agent:{id}")).collect::<Vec<_>>();
    for chunk in keys.chunks(128) {
        if state
            .store
            .settings_many(chunk)
            .await?
            .iter()
            .any(|profile| profile["name"].as_str().is_some_and(matches))
        {
            return Err(taken());
        }
    }
    Ok(())
}
