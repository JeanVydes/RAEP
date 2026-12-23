//! Validation and operation-reference discovery for the reference vocabulary.
use super::Component;
use crate::{ReferenceResource, ResourceRef};
use raep_types::{OperationReference, PresentationError, PresentationLimits};

pub(super) fn validate_component(
    component: &Component,
    limits: &PresentationLimits,
    depth: usize,
    budget: &mut usize,
) -> Result<(), PresentationError> {
    if depth > limits.max_depth {
        return Err(PresentationError::TooDeep);
    }
    *budget = budget
        .checked_sub(1)
        .ok_or(PresentationError::TooManyNodes)?;
    let child_depth = depth.checked_add(1).ok_or(PresentationError::TooDeep)?;
    match component {
        Component::Text { text } | Component::Markdown { text } => validate_str(text, limits)?,
        Component::Properties { entries } => {
            check_len(entries.len(), limits)?;
            for (key, value) in entries {
                validate_str(key, limits)?;
                validate_component(value, limits, child_depth, budget)?;
            }
        }
        Component::List { items, .. }
        | Component::Group {
            children: items, ..
        } => {
            check_len(items.len(), limits)?;
            for item in items {
                validate_component(item, limits, child_depth, budget)?;
            }
        }
        Component::Table { columns, rows } => {
            check_len(columns.len(), limits)?;
            check_len(rows.len(), limits)?;
            for column in columns {
                validate_str(column, limits)?;
            }
            for row in rows {
                check_len(row.len(), limits)?;
                for cell in row {
                    validate_component(cell, limits, child_depth, budget)?;
                }
            }
        }
        Component::Progress { label, .. } => {
            if let Some(label) = label {
                validate_str(label, limits)?;
            }
        }
        Component::Status { text, .. } => validate_str(text, limits)?,
        Component::Metric { name, unit, .. } => {
            validate_str(name, limits)?;
            if let Some(unit) = unit {
                validate_str(unit, limits)?;
            }
        }
        Component::Series { label, samples } => {
            validate_str(label, limits)?;
            check_len(samples.len(), limits)?;
        }
        Component::Action {
            operation, label, ..
        } => {
            validate_str(operation.name.as_str(), limits)?;
            validate_str(operation.version.as_str(), limits)?;
            validate_str(label, limits)?;
        }
        Component::Form {
            operation,
            submit_label,
            fields,
        } => {
            validate_str(operation.name.as_str(), limits)?;
            validate_str(operation.version.as_str(), limits)?;
            validate_str(submit_label, limits)?;
            check_len(fields.len(), limits)?;
            for field in fields {
                validate_str(&field.name, limits)?;
                validate_str(&field.label, limits)?;
            }
        }
        Component::Artifact {
            artifact_id,
            mime_type,
            name,
            alt,
        } => {
            validate_str(artifact_id.as_str(), limits)?;
            for value in [mime_type, name, alt].into_iter().flatten() {
                validate_str(value, limits)?;
            }
        }
        Component::Unknown => {}
    }
    Ok(())
}

pub(super) fn operations(
    component: &Component,
    default_resource: &ResourceRef,
) -> Vec<OperationReference<ReferenceResource>> {
    let mut operations = Vec::new();
    let mut pending = vec![component];
    while let Some(node) = pending.pop() {
        match node {
            Component::Action { operation, .. } | Component::Form { operation, .. } => {
                operations.push(OperationReference {
                    contract: operation.clone(),
                    resource: default_resource.clone(),
                });
            }
            Component::Group { children, .. }
            | Component::List {
                items: children, ..
            } => {
                pending.extend(children);
            }
            Component::Properties { entries } => {
                pending.extend(entries.iter().map(|(_, value)| value));
            }
            Component::Table { rows, .. } => pending.extend(rows.iter().flatten()),
            Component::Text { .. }
            | Component::Markdown { .. }
            | Component::Progress { .. }
            | Component::Status { .. }
            | Component::Metric { .. }
            | Component::Series { .. }
            | Component::Artifact { .. }
            | Component::Unknown => {}
        }
    }
    operations
}

fn validate_str(value: &str, limits: &PresentationLimits) -> Result<(), PresentationError> {
    if value.chars().count() > limits.max_string_chars {
        return Err(PresentationError::StringTooLong);
    }
    Ok(())
}

fn check_len(len: usize, limits: &PresentationLimits) -> Result<(), PresentationError> {
    if len > limits.max_items {
        return Err(PresentationError::TooManyItems);
    }
    Ok(())
}
