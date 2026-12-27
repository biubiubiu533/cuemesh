//! Resolve name and path collisions under the registry lock, before creating
//! a directory. A repeated request must select the same canonical identity.
use super::*;
use project_scope::Boundary;
use std::path::Path;

pub(super) fn check_location(root: &Path) -> Result<(), ServerError> {
    let path = projects_store_path(root);
    for (target, directory) in [(root, true), (path.as_path(), false)] {
        let metadata = match target.symlink_metadata() {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(_) => return Err(invalid("Project registry location is unavailable")),
            Ok(metadata) => metadata,
        };
        #[cfg(windows)]
        {
            use std::os::windows::fs::MetadataExt;
            if metadata.file_attributes() & 0x400 != 0 {
                return Err(invalid("Project registry location is redirected"));
            }
        }
        if metadata.is_symlink()
            || (directory && !metadata.is_dir())
            || (!directory && !metadata.is_file())
        {
            return Err(invalid("Project registry location is invalid"));
        }
    }
    Ok(())
}

pub(super) fn save(root: &Path, store: &ProjectsStore) -> Result<(), ServerError> {
    check_location(root)?;
    save_projects_store(root, store)?;
    if load_projects_store(root)? != *store {
        return Err(ServerError::Conflict(
            "Project registry changed during save".into(),
        ));
    }
    Ok(())
}

pub(super) enum Resolution {
    Existing(RegisteredProject),
    New(RegisteredProject),
}

pub(super) fn resolve(
    boundary: &Boundary,
    store: &ProjectsStore,
    request: &CreateProjectArgs,
    name: &str,
    mode: &str,
) -> Result<(Resolution, bool), ServerError> {
    let attach = request
        .path
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|path| boundary.existing(path))
        .transpose()?;
    let root = request
        .root
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let parent = match &attach {
        Some(_) if root.is_some() => {
            return Err(invalid("Choose an existing path or a creation root"))
        }
        Some(_) => None,
        None => Some(boundary.creation_root(root)?),
    };
    let mut n = 1usize;
    loop {
        let label = if n == 1 {
            name.to_owned()
        } else {
            format!("{name}-{n}")
        };
        let path = if let Some(dir) = &parent {
            let candidate = dir.join(slugify_project_name(&label));
            let target = boundary.candidate(&candidate)?;
            if !paths_equal(&candidate.to_string_lossy(), &target.to_string_lossy()) {
                return Err(invalid("Project directory was redirected"));
            }
            target
                .into_os_string()
                .into_string()
                .map_err(|_| invalid("Invalid project path"))?
        } else {
            attach
                .clone()
                .ok_or_else(|| invalid("Missing project path"))?
        };

        let same_path = store.projects.iter().find(|p| paths_equal(&p.path, &path));
        if let Some(existing) = same_path {
            let exact = existing.name.eq_ignore_ascii_case(&label);
            if exact
                || mode == "reuse"
                || (mode == "suffix"
                    && attach.is_some()
                    && is_numeric_suffix_of(&existing.name, name))
            {
                boundary.registered(existing)?;
                return Ok((Resolution::Existing(existing.clone()), !exact || n > 1));
            }
            if attach.is_some() || mode != "suffix" {
                return Err(invalid(
                    "Project path is already registered under another name",
                ));
            }
        }
        let same_name = store
            .projects
            .iter()
            .find(|p| p.name.eq_ignore_ascii_case(&label));
        if let Some(existing) = same_name {
            if mode == "reuse" {
                boundary.registered(existing)?;
                return Ok((Resolution::Existing(existing.clone()), true));
            }
        }
        let occupied = parent.is_some()
            && Path::new(&path)
                .try_exists()
                .map_err(|_| invalid("Cannot verify the project location"))?;
        if same_name.is_none() && same_path.is_none() && !occupied {
            return Ok((
                Resolution::New(RegisteredProject {
                    id: local_project_id(&path),
                    name: label,
                    kind: "local_workspace".into(),
                    path,
                    source: if attach.is_some() {
                        "attached"
                    } else {
                        "created"
                    }
                    .into(),
                }),
                n > 1,
            ));
        }
        if mode != "suffix" {
            return Err(invalid("Project name or directory is already in use. Choose a different name or attach the folder explicitly."));
        }
        n += 1;
    }
}

pub(super) fn publish(
    root: &Path,
    boundary: &Boundary,
    mut store: ProjectsStore,
    resolution: Resolution,
    select: bool,
    collision: bool,
) -> Result<Value, ServerError> {
    let reused = matches!(resolution, Resolution::Existing(_));
    let project = match resolution {
        Resolution::Existing(project) | Resolution::New(project) => project,
    };
    let created = !reused && project.source == "created";
    if created {
        let path = Path::new(&project.path);
        boundary.create_parents(
            path.parent()
                .ok_or_else(|| invalid("Missing project parent"))?,
        )?;
        if boundary.candidate(path)? != path {
            return Err(invalid("Project location changed during creation"));
        }
        std::fs::create_dir(path).map_err(|_| invalid("Cannot create the project directory"))?;
    }
    boundary.registered(&project)?;
    if !reused {
        store.projects.push(project.clone());
    }
    if select {
        store.active_project_id = Some(project.id.clone());
    }
    if !reused || select {
        save(root, &store)?;
    }
    Ok(json!({
        "project":project, "created":created, "reused":reused, "collision":collision,
        "selected":store.active_project_id.as_deref() == Some(&project.id),
    }))
}
