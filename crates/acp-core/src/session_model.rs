//! Standard ACP model selector shared by harnesses with runtime model discovery.

use crate::acp;
use crate::schema::{
    SessionConfigOption, SessionConfigOptionCategory, SessionConfigOptionValue,
    SessionConfigSelectOption,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ModelChoice {
    pub id: String,
    pub name: String,
    pub description: Option<String>,
}

/// Keep an unlisted launch model selectable after switching away from it.
/// An empty discovery result never enables model selection.
pub fn include_model(catalog: &mut Vec<ModelChoice>, current: &str) {
    if !catalog.is_empty() && !catalog.iter().any(|m| m.id == current) {
        catalog.push(ModelChoice {
            id: current.to_owned(),
            name: current.to_owned(),
            description: None,
        });
    }
}

#[must_use]
pub fn model_config_option(current: &str, catalog: &[ModelChoice]) -> Option<SessionConfigOption> {
    if catalog.is_empty() {
        return None;
    }
    let mut choices: Vec<_> = catalog
        .iter()
        .map(|m| {
            SessionConfigSelectOption::new(m.id.clone(), m.name.clone())
                .description(m.description.clone())
        })
        .collect();
    if !catalog.iter().any(|m| m.id == current) {
        choices.push(SessionConfigSelectOption::new(current.to_owned(), current));
    }
    Some(
        SessionConfigOption::select("model", "Model", current.to_owned(), choices)
            .category(SessionConfigOptionCategory::Model),
    )
}

pub fn select_model<'a>(
    value: &SessionConfigOptionValue,
    catalog: &'a [ModelChoice],
) -> acp::Result<&'a ModelChoice> {
    let SessionConfigOptionValue::Id { value } = value else {
        return Err(acp::Error::invalid_params().data("`model` expects a select value id"));
    };
    catalog
        .iter()
        .find(|m| m.id == value.0.as_ref())
        .ok_or_else(|| acp::Error::invalid_params().data("unknown or unavailable model"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn models() -> Vec<ModelChoice> {
        vec![ModelChoice {
            id: "small".into(),
            name: "Small".into(),
            description: Some("Fast".into()),
        }]
    }

    #[test]
    fn selector_requires_discovery_and_includes_the_current_model_once() {
        assert!(model_config_option("custom", &[]).is_none());
        let mut models = models();
        let option = model_config_option("custom", &models).unwrap();
        assert_eq!(
            json!(option),
            json!({
                "configId":"model", "name":"Model", "category":"model", "type":"select",
                "currentValue":"custom", "options":[
                    {"value":"small","name":"Small","description":"Fast"},
                    {"value":"custom","name":"custom"}
                ]
            })
        );
        include_model(&mut models, "custom");
        include_model(&mut models, "custom");
        assert_eq!(model_config_option("custom", &models).unwrap(), option);
        assert_eq!(
            select_model(&"custom".into(), &models).unwrap().id,
            "custom"
        );
    }

    #[test]
    fn rejects_boolean_unknown_and_unavailable_models() {
        for value in [true.into(), "unknown".into()] {
            assert_eq!(
                select_model(&value, &models()).unwrap_err().code,
                acp::ErrorCode::INVALID_PARAMS
            );
        }
        let mut empty = vec![];
        include_model(&mut empty, "custom");
        assert!(select_model(&"custom".into(), &empty).is_err());
    }
}
