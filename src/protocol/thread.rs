//! app-server thread の開始 parameter、identity、approval policy、runtime status を定義する。
//!
//! public request 型は caller が指定する optional override だけを保持する。thread/start response から
//! thread ID と初期実効設定を deserialize し、public API で返す。

use std::fmt;

use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value};

use super::turn::{ReasoningEffort, SandboxPolicy};

/// app-server が thread ごとに発行する stable identifier。
#[derive(Clone, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
#[serde(transparent)]
pub struct ThreadId(String);

impl ThreadId {
    /// wire value または保存済み value から thread ID を生成する。
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    /// allocation せず underlying string を参照する。
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ThreadId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

/// thread/start で要求する sandbox の coarse-grained mode。
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum SandboxMode {
    /// workspace を含めて write を許可しない。
    ReadOnly,
    ///指定された workspace root への write を許可する。
    WorkspaceWrite,
    /// sandbox による filesystem 制限を行わない。
    DangerFullAccess,
}

/// approval request を最終的に判断する主体。
#[derive(Clone, Debug, Deserialize, Serialize)]
pub enum ApprovalsReviewer {
    /// user または caller 側 UI が判断する。
    #[serde(rename = "user")]
    User,
    /// app-server の automatic review が判断する。
    #[serde(rename = "auto_review")]
    AutoReview,
    /// guardian subagent が判断する。
    #[serde(rename = "guardian_subagent")]
    GuardianSubagent,
}

///単純 policy または category ごとの granular policy として表現する approval 設定。
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(untagged)]
pub enum AskForApproval {
    Simple(SimpleApprovalPolicy),
    Granular { granular: GranularApprovalPolicy },
}

///全 approval category に共通で適用する単純 policy。
#[derive(Clone, Debug, Deserialize, Serialize)]
pub enum SimpleApprovalPolicy {
    /// untrusted と判断された操作だけ user approval を要求する。
    #[serde(rename = "untrusted")]
    Untrusted,
    /// app-server が必要と判断した時点で approval を要求する。
    #[serde(rename = "on-request")]
    OnRequest,
    /// approval request を生成しない。
    #[serde(rename = "never")]
    Never,
}

/// approval category ごとに request の有効・無効を指定する policy。
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct GranularApprovalPolicy {
    /// MCP elicitation に user approval を要求する。
    pub mcp_elicitations: bool,
    /// rule 変更に user approval を要求する。
    pub rules: bool,
    /// sandbox escalation に user approval を要求する。
    pub sandbox_approval: bool,
    /// permission request の override。未指定なら server default を使用する。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_permissions: Option<bool>,
    /// skill 使用 approval の override。未指定なら server default を使用する。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub skill_approval: Option<bool>,
}

/// app-server が応答生成へ適用する personality preset。
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum Personality {
    None,
    Friendly,
    Pragmatic,
}

#[derive(Clone, Debug, Serialize)]
enum DynamicToolType {
    #[serde(rename = "function")]
    Function,
}

/// thread/start で登録する client-side function tool。
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DynamicToolSpec {
    #[serde(rename = "type")]
    tool_type: DynamicToolType,
    pub name: String,
    pub description: String,
    pub input_schema: Value,
}

impl DynamicToolSpec {
    /// client-side function tool を生成する。
    pub fn function(
        name: impl Into<String>,
        description: impl Into<String>,
        input_schema: Value,
    ) -> Self {
        Self {
            tool_type: DynamicToolType::Function,
            name: name.into(),
            description: description.into(),
            input_schema,
        }
    }
}

/// thread/start request で default 設定を上書きする optional parameter。
///
/// `None` の field は payload から省略し、app-server 側の default または configuration を維持する。
#[derive(Clone, Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ThreadStartParams {
    /// thread の sandbox mode override。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sandbox: Option<SandboxMode>,
    /// approval policy override。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub approval_policy: Option<AskForApproval>,
    /// 承認の判断を担当する主体。省略時はサーバーの設定に従い、`auto_review` になる場合もある。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub approvals_reviewer: Option<ApprovalsReviewer>,
    /// model へ渡す base instruction override。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base_instructions: Option<String>,
    /// app-server configuration の raw override map。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub config: Option<Map<String, Value>>,
    /// thread の working directory override。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    /// developer instruction override。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub developer_instructions: Option<String>,
    /// session が開始された user action の分類。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_start_source: Option<ThreadStartSource>,
    /// response personality override。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub personality: Option<Personality>,
    /// persistent history の対象外とする thread かどうか。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ephemeral: Option<bool>,
    /// request を発行した higher-level service 名。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub service_name: Option<String>,
    /// caller 固有の thread source label。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thread_source: Option<String>,
    /// thread に固定する environment 選択。空配列は environment access を無効化する。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub environments: Option<Vec<Value>>,
    /// client process が提供する dynamic tool。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dynamic_tools: Option<Vec<DynamicToolSpec>>,
    /// model service tier override。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub service_tier: Option<String>,
    /// model 名 override。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// model provider override。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model_provider: Option<String>,
}

/// thread/start を開始した client-side action。
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum ThreadStartSource {
    /// application startup に伴う新規 thread。
    Startup,
    ///既存 conversation の clear に伴う新規 thread。
    Clear,
}

/// `thread/start`でapp-serverが返したthread IDと初期実効設定。
#[derive(Clone, Debug)]
pub struct ThreadStartOutcome {
    pub thread_id: ThreadId,
    pub model: String,
    pub reasoning_effort: Option<ReasoningEffort>,
    pub approval_policy: AskForApproval,
    pub approvals_reviewer: ApprovalsReviewer,
    pub sandbox: SandboxPolicy,
    pub cwd: String,
    pub model_provider: String,
}

/// thread/start response から公開する thread ID と初期実効設定。
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ThreadStartResponse {
    #[serde(deserialize_with = "super::deserialize_object")]
    pub sandbox: SandboxPolicy,
    pub approval_policy: AskForApproval,
    pub approvals_reviewer: ApprovalsReviewer,
    pub cwd: String,
    pub model: String,
    pub model_provider: String,
    pub reasoning_effort: Option<ReasoningEffort>,
    #[serde(deserialize_with = "super::deserialize_object")]
    pub thread: WireThread,
}

/// thread/start response に埋め込まれた thread の識別情報。
#[derive(Debug, Deserialize)]
pub(crate) struct WireThread {
    pub id: ThreadId,
}

/// `thread/turns/list` で取得する履歴ページの指定。
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ThreadTurnsListParams {
    pub thread_id: ThreadId,
    /// 前ページの `next_cursor`。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    /// 1 ページに取得する turn 数。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
    /// 履歴を辿る方向。`"asc"` または `"desc"`。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sort_direction: Option<String>,
    /// turn item の詳細度。`"notLoaded"`、`"summary"`、または `"full"`。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub items_view: Option<String>,
}

/// `thread/turns/list` が返した履歴ページ。
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ThreadTurnsListResponse {
    /// app-server が返した順序と各 turn の追加フィールドを保持した JSON。
    #[serde(deserialize_with = "deserialize_thread_turns")]
    pub data: Vec<Value>,
    /// 次ページを取得するためのカーソル。履歴の末尾では `None`。
    pub next_cursor: Option<String>,
}

fn deserialize_thread_turns<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Vec<Value>, D::Error> {
    let Value::Array(turns) = Value::deserialize(deserializer)? else {
        return Err(serde::de::Error::custom("turn data must be an array"));
    };
    // 旧 Turn と ThreadTurnsListTurn に共通する必須フィールドだけを検証する。
    for turn in &turns {
        if !turn.get("id").is_some_and(Value::is_string) {
            return Err(serde::de::Error::custom("turn id must be a string"));
        }
        if !turn.get("status").is_some_and(Value::is_string) {
            return Err(serde::de::Error::custom("turn status must be a string"));
        }
        if !turn.get("items").is_some_and(Value::is_array) {
            return Err(serde::de::Error::custom("turn items must be an array"));
        }
    }
    Ok(turns)
}

/// app-server thread の current activity state。
///
/// variant は protocol 拡張で追加され得るため、exhaustive match を前提にしてはならない。
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "type", rename_all = "camelCase")]
#[non_exhaustive]
pub enum ThreadStatus {
    /// thread data が runtime へ load されていない。
    NotLoaded,
    /// active turn がなく、request を受理できる。
    Idle,
    /// thread 固有の system error が発生している。
    SystemError,
    /// turn または approval flow が進行中である。
    Active {
        #[serde(rename = "activeFlags")]
        active_flags: Vec<ThreadActiveFlag>,
    },
}

/// active thread が外部 action を待っている理由。
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum ThreadActiveFlag {
    /// approval response を待機している。
    WaitingOnApproval,
    /// user-input response を待機している。
    WaitingOnUserInput,
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn thread_params_serialize_dynamic_tools_and_empty_environments() {
        let params = ThreadStartParams {
            environments: Some(Vec::new()),
            dynamic_tools: Some(vec![DynamicToolSpec::function(
                "get_board",
                "Get the current board",
                json!({"type": "object", "properties": {}}),
            )]),
            ..Default::default()
        };

        let value = serde_json::to_value(params).unwrap();
        assert_eq!(value["environments"], json!([]));
        assert_eq!(value["dynamicTools"][0]["type"], "function");
        assert_eq!(value["dynamicTools"][0]["name"], "get_board");
        assert!(value["dynamicTools"][0].get("deferLoading").is_none());
        assert!(value["dynamicTools"][0].get("outputSchema").is_none());
    }
}
