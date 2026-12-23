//! Domain-owned presentation validation for the service widget vocabulary.
use super::domain::ServiceWidget;
use raep_types::{
    OperationContractId, PresentationError, PresentationLimits, PresentationVocabulary,
};

impl PresentationVocabulary for ServiceWidget {
    fn validate(&self, limits: &PresentationLimits) -> Result<(), PresentationError> {
        let mut budget = limits.max_nodes;
        validate_widget(self, limits, 1, &mut budget)
    }

    fn operations(&self) -> Vec<OperationContractId> {
        let mut operations = Vec::new();
        let mut pending = vec![self];
        while let Some(widget) = pending.pop() {
            match widget {
                ServiceWidget::Command { operation, .. } => operations.push(operation.clone()),
                ServiceWidget::Rack { slots, .. } => {
                    pending.extend(slots.iter().map(|slot| slot.widget.as_ref()));
                }
                ServiceWidget::Gauge { .. } | ServiceWidget::Banner { .. } => {}
            }
        }
        operations
    }
}

fn validate_widget(
    widget: &ServiceWidget,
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
    match widget {
        ServiceWidget::Gauge { label, percent } => {
            validate_text(label, limits)?;
            if *percent > 100 {
                return Err(PresentationError::Invalid {
                    reason: "gauge percent exceeds 100".into(),
                });
            }
        }
        ServiceWidget::Rack { title, slots } => {
            validate_text(title, limits)?;
            if slots.len() > limits.max_items {
                return Err(PresentationError::TooManyItems);
            }
            for slot in slots {
                validate_text(&slot.name, limits)?;
                validate_widget(&slot.widget, limits, child_depth, budget)?;
            }
        }
        ServiceWidget::Banner { text } => validate_text(text, limits)?,
        ServiceWidget::Command { operation, caption } => {
            validate_text(operation.name.as_str(), limits)?;
            validate_text(operation.version.as_str(), limits)?;
            validate_text(caption, limits)?;
        }
    }
    Ok(())
}

fn validate_text(value: &str, limits: &PresentationLimits) -> Result<(), PresentationError> {
    if value.chars().count() > limits.max_string_chars {
        return Err(PresentationError::StringTooLong);
    }
    Ok(())
}
