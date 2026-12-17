use nebula_connector_sdk::Connector;
use nebula_connectors::{
    box_files::BoxFiles,
    confluence::Confluence,
    dropbox::Dropbox,
    github::GitHub,
    gmail::Gmail,
    google_drive::GoogleDrive,
    jira::Jira,
    microsoft_files::{OneDrive, SharePoint},
    notion::Notion,
    outlook::Outlook,
    slack::Slack,
    teams::Teams,
};

pub fn connector(provider: &str) -> Option<&'static dyn Connector> {
    Some(match provider {
        "slack" => &Slack,
        "google_drive" => &GoogleDrive,
        "gmail" => &Gmail,
        "onedrive" => &OneDrive,
        "sharepoint" => &SharePoint,
        "outlook" => &Outlook,
        "teams" => &Teams,
        "notion" => &Notion,
        "confluence" => &Confluence,
        "jira" => &Jira,
        "box" => &BoxFiles,
        "dropbox" => &Dropbox,
        "github" => &GitHub,
        _ => return None,
    })
}
