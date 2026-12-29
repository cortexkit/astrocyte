//! App and reader policies. Producer, saved, payer, chat, and settings names
//! have separate roles, even when some apps use the same spelling for them.

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Lineage {
    None,
    Session,
    PayerSession,
    Mapper,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PayerMain {
    Transcript,
    Rowless,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PayerRules {
    pub name: &'static str,
    pub main: PayerMain,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ChatReference {
    Thalamus(&'static str),
    ModelRunner(&'static str),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CacheScope {
    LiveAndHistory,
    HistoryOnly,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct CacheRules {
    pub served_as: &'static str,
    pub scope: CacheScope,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum StepPolicy {
    All,
    ExcludeSideCalls(&'static [&'static str]),
    None,
    PayerMain,
    WholeAttempts,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AppRules {
    pub producer: &'static str,
    pub lineage: Lineage,
    pub payer: Option<PayerRules>,
    pub(crate) saved_alias: Option<&'static str>,
    pub(crate) unmanaged: bool,
    pub(crate) chat: Option<ChatReference>,
    pub(crate) cache: Option<CacheRules>,
    pub(crate) steps: StepPolicy,
}

macro_rules! alias {
    (none) => {
        None
    };
    ($name:literal) => {
        Some($name)
    };
}

macro_rules! cache {
    (none) => {
        None
    };
    (($scope:ident, $name:literal)) => {
        Some(CacheRules {
            served_as: $name,
            scope: CacheScope::$scope,
        })
    };
}

macro_rules! payer {
    (none) => {
        None
    };
    (($name:literal, $main:ident)) => {
        Some(PayerRules {
            name: $name,
            main: PayerMain::$main,
        })
    };
}

macro_rules! step_policy {
    (ExcludeSideCalls [$($glob:literal),+]) => { StepPolicy::ExcludeSideCalls(&[$($glob),+]) };
    ($rule:ident []) => { StepPolicy::$rule };
}

// Flatten eligible producers in table order, with a saved alias immediately
// after its producer. Emit both forms from the same sequence of literals.
macro_rules! unmanaged_names {
    ([$($out:literal,)*]; false $producer:literal $alias:tt; $($rest:tt)*) => {
        unmanaged_names!([$($out,)*]; $($rest)*);
    };
    ([$($out:literal,)*]; true $producer:literal none; $($rest:tt)*) => {
        unmanaged_names!([$($out,)* $producer,]; $($rest)*);
    };
    ([$($out:literal,)*]; true $producer:literal $alias:literal; $($rest:tt)*) => {
        unmanaged_names!([$($out,)* $producer, $alias,]; $($rest)*);
    };
    ([$first:literal, $($rest:literal,)*];) => {
        pub(crate) const UNMANAGED_PRODUCERS: [&str; 1 $(+ { let _ = $rest; 1 })*] =
            unmanaged_producers();

        macro_rules! app_unmanaged_producers_sql {
            () => { concat!("'", $first, "'" $(, ",'", $rest, "'")*) };
        }
    };
}

macro_rules! cache_name_literal {
    (($scope:ident, $name:literal)) => {
        $name
    };
}

macro_rules! payer_name_literal {
    (($name:literal, $main:ident)) => {
        $name
    };
}

macro_rules! transcript_lineage {
    (None, $session:ident) => {
        None
    };
    (Session, $session:ident) => {
        $session.map(str::to_owned)
    };
}

macro_rules! define_apps {
    ($d:tt; transcripts: $(
        $transcript:ident {
            producer: $producer:literal,
            saved_alias: $alias:tt,
            lineage: $lineage:ident,
            $($rules:tt)*
        }
    )+; other_apps: $($other:tt)+) => {
        define_apps! { @all $d; $(
            $transcript {
                producer: $producer,
                saved_alias: $alias,
                lineage: $lineage,
                $($rules)*
            }
        )+ $($other)+ }

        /// Apps whose calls come from a transcript mapper.
        #[derive(Clone, Copy, Debug, Eq, PartialEq)]
        pub enum TranscriptApp { $($transcript),+ }

        impl TranscriptApp {
            pub(crate) const fn producer(self) -> &'static str {
                match self {
                    $(Self::$transcript => App::$transcript.rules().producer),+
                }
            }

            pub(crate) fn producer_lineage(self, session: Option<&str>) -> Option<String> {
                match self {
                    $(Self::$transcript => transcript_lineage!($lineage, session)),+
                }
            }
        }
    };
    (@all $d:tt; $(
        $app:ident {
            producer: $producer:literal,
            saved_alias: $alias:tt,
            lineage: $lineage:ident,
            unmanaged: $unmanaged:tt,
            chat: $chat:expr,
            payer: $payer:tt,
            cache: $cache:tt,
            steps: $steps:ident [$($glob:literal),*],
        }
    )+) => {
        #[derive(Clone, Copy, Debug, Eq, PartialEq)]
        pub enum App { $($app),+ }

        impl App {
            pub const ALL: &'static [Self] = &[$(Self::$app),+];

            pub const fn rules(self) -> &'static AppRules {
                match self {
                    $(Self::$app => &AppRules {
                        producer: $producer,
                        saved_alias: alias!($alias),
                        lineage: Lineage::$lineage,
                        unmanaged: $unmanaged,
                        chat: $chat,
                        payer: payer!($payer),
                        cache: cache!($cache),
                        steps: step_policy!($steps [$($glob),*]),
                    }),+
                }
            }
        }

        unmanaged_names!([]; $($unmanaged $producer $alias;)+);

        macro_rules! app_sql {
            $(
                (producer $app) => { $producer };
                (cache_name $app) => { cache_name_literal!($cache) };
                (payer_name $app) => { payer_name_literal!($payer) };
                (side_arms $app, $d event:literal) => {
                    concat!("" $(,
                        " OR +", $d event, ".producer='", $producer,
                        "' AND +", $d event, ".producer_ref GLOB '", $glob, "'"
                    )*)
                };
            )+
        }
    };
}

define_apps! {
    $;
    transcripts:
    ClaudeCode {
        producer: "claude-code",
        saved_alias: none,
        // Request IDs identify the call across files without a session qualifier.
        lineage: None,
        unmanaged: true,
        chat: Some(ChatReference::Thalamus("claude-code")),
        payer: ("claude-code", Transcript),
        cache: (LiveAndHistory, "claude-code"),
        steps: ExcludeSideCalls ["*:advisor:*", "*:compaction:*"],
    }
    Codex {
        producer: "codex",
        saved_alias: none,
        // A resumed rollout and its subagent forks carry the conversation ID.
        lineage: Session,
        unmanaged: true,
        chat: None,
        payer: none,
        cache: (LiveAndHistory, "codex"),
        steps: All [],
    }
    OpenCode {
        producer: "opencode",
        saved_alias: "opencode-v2",
        // The message ID is the primary key, independent of the session.
        lineage: None,
        unmanaged: true,
        chat: Some(ChatReference::Thalamus("opencode2")),
        payer: ("opencode", Transcript),
        cache: (LiveAndHistory, "opencode"),
        steps: ExcludeSideCalls ["compaction:*"],
    }
    Pi {
        producer: "pi",
        saved_alias: none,
        // Forks retain both response IDs and the fallback key built from the entry and its usage.
        lineage: None,
        unmanaged: true,
        chat: Some(ChatReference::Thalamus("pi")),
        payer: ("pi", Transcript),
        cache: (LiveAndHistory, "pi"),
        steps: ExcludeSideCalls ["pi:operation:*"],
    }
    Gemini {
        producer: "gemini",
        saved_alias: none,
        // Copies of the same chat retain the recording's session ID.
        lineage: Session,
        unmanaged: true,
        chat: None,
        payer: none,
        cache: (LiveAndHistory, "gemini"),
        steps: All [],
    }
    Goose {
        producer: "goose",
        saved_alias: none,
        lineage: Session,
        unmanaged: true,
        chat: None,
        payer: none,
        cache: none,
        steps: None [],
    }
    OhMyPi {
        producer: "omp",
        saved_alias: none,
        // Entry IDs are scoped to the session in the file header.
        lineage: Session,
        unmanaged: true,
        chat: None,
        payer: none,
        cache: (LiveAndHistory, "omp"),
        steps: ExcludeSideCalls ["omp:operation:*"],
    }
    Kimi {
        producer: "kimi",
        saved_alias: none,
        // Kimi Code references are session-scoped; CLI replays also use the session ID.
        lineage: Session,
        unmanaged: true,
        chat: None,
        payer: none,
        cache: (LiveAndHistory, "kimi"),
        steps: ExcludeSideCalls ["kimi:operation:*"],
    }
    ; other_apps:
    Antigravity {
        producer: "thalamus-harness",
        saved_alias: none,
        lineage: PayerSession,
        unmanaged: false,
        chat: Some(ChatReference::Thalamus("antigravity")),
        payer: ("antigravity", Rowless),
        cache: (LiveAndHistory, "antigravity"),
        steps: PayerMain [],
    }
    ModelRunner {
        producer: "broca",
        saved_alias: none,
        lineage: Mapper,
        unmanaged: false,
        chat: Some(ChatReference::ModelRunner("broca")),
        payer: none,
        cache: (HistoryOnly, "broca"),
        steps: WholeAttempts [],
    }
}
#[cfg(test)]
pub(crate) use app_unmanaged_producers_sql as unmanaged_producers_sql;

impl App {
    pub fn from_payer_name(name: &str) -> Option<Self> {
        Self::ALL
            .iter()
            .copied()
            .find(|app| app.rules().payer.is_some_and(|payer| payer.name == name))
    }

    pub(crate) fn from_cache_harness(harness: &str) -> Option<Self> {
        Self::ALL.iter().copied().find(|app| {
            app.rules()
                .cache
                .is_some_and(|cache| cache.served_as == harness)
        })
    }

    /// Resolve a recorded producer, not a settings key, payer name or saved alias.
    /// The payer kind must come from the record at the event's exact reference.
    #[cfg(test)]
    pub(crate) fn from_recorded_call(
        producer: &str,
        harness: Option<&str>,
        payer_kind: Option<&str>,
    ) -> Option<Self> {
        Self::ALL.iter().copied().find(|app| {
            let rules = app.rules();
            rules.producer == producer
                && (rules.steps != StepPolicy::PayerMain
                    || rules.payer.is_some_and(|payer| {
                        harness == Some(payer.name) && payer_kind == Some("main")
                    }))
        })
    }
}

const fn unmanaged_producers<const N: usize>() -> [&'static str; N] {
    let mut names = [""; N];
    let mut count = 0;
    let mut index = 0;
    while index < App::ALL.len() {
        let rules = App::ALL[index].rules();
        if rules.unmanaged {
            names[count] = rules.producer;
            count += 1;
            if let Some(alias) = rules.saved_alias {
                names[count] = alias;
                count += 1;
            }
        }
        index += 1;
    }
    assert!(count == N);
    names
}

const fn live_cache_name(app: App) -> &'static str {
    match app.rules().cache {
        Some(CacheRules {
            served_as,
            scope: CacheScope::LiveAndHistory,
        }) => served_as,
        _ => panic!("a live cache harness must serve a live feed"),
    }
}

// The payer harness is live, but its name is not a producer. Keep it out of
// the producer IN list: payer steps need the harness and the joined payer row.
macro_rules! live_cache_order {
    ($payer:ident; $first:ident $(, $rest:ident)*) => {
        pub(crate) const LIVE_CACHE_HARNESSES: [&str; 2 $(+ { let _ = App::$rest; 1 })*] = [
            live_cache_name(App::$payer), live_cache_name(App::$first), $(live_cache_name(App::$rest)),*
        ];

        macro_rules! app_live_cache_producers_sql {
            () => {
                concat!("('", app_sql!(producer $first), "'"
                    $(, ",'", app_sql!(producer $rest), "'")*, ")")
            };
        }
    };
}

live_cache_order!(Antigravity; ClaudeCode, Codex, Gemini, Kimi, OhMyPi, OpenCode, Pi);
#[cfg(test)]
pub(crate) use app_live_cache_producers_sql as live_cache_producers_sql;

pub(crate) const HISTORY_ONLY_CACHE_HARNESSES: [&str; 1] = {
    let mut names = [""; 1];
    let mut count = 0;
    let mut index = 0;
    while index < App::ALL.len() {
        if let Some(CacheRules {
            served_as,
            scope: CacheScope::HistoryOnly,
        }) = App::ALL[index].rules().cache
        {
            names[count] = served_as;
            count += 1;
        }
        index += 1;
    }
    assert!(count == names.len());
    names
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IngestSetting {
    Own { stopped_when_disabled: bool },
    Shared(Source),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CopyPolicy {
    None,
    RecordedReference,
    DeclaredEventId,
    DeclaredFirstPayload,
    CreationTime,
    DeclaredCutoff,
    RankedFork,
    ResponseId,
    MessageId,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SourceRules {
    pub key: &'static str,
    pub app: Option<App>,
    pub setting: IngestSetting,
    pub label: Option<&'static str>,
    pub copies: CopyPolicy,
}

macro_rules! define_sources {
    ($(
        $source:ident => $key:literal {
            app: $app:expr,
            setting: $setting:expr,
            label: $label:expr,
            copies: $copies:ident,
        }
    )+) => {
        #[derive(Clone, Copy, Debug, Eq, PartialEq)]
        pub enum Source { $($source),+ }

        impl Source {
            pub const ALL: &'static [Self] = &[$(Self::$source),+];

            pub const fn rules(self) -> &'static SourceRules {
                match self {
                    $(Self::$source => &SourceRules {
                        key: $key,
                        app: $app,
                        setting: $setting,
                        label: $label,
                        copies: CopyPolicy::$copies,
                    }),+
                }
            }

            pub fn from_key(key: &str) -> Option<Self> {
                match key {
                    $($key => Some(Self::$source),)+
                    _ => None,
                }
            }
        }
    };
}

define_sources! {
    ClaudeCode => "claude-code" {
        app: Some(App::ClaudeCode),
        setting: IngestSetting::Own { stopped_when_disabled: true },
        label: Some("Claude Code"),
        copies: RecordedReference,
    }
    ClaudeCodeThalamus => "claude-code-thalamus" {
        app: Some(App::ClaudeCode),
        setting: IngestSetting::Own { stopped_when_disabled: false },
        label: Some("Claude Code in Third-Party Harnesses"),
        copies: DeclaredEventId,
    }
    PiThalamus => "pi-thalamus" {
        app: Some(App::Pi),
        setting: IngestSetting::Own { stopped_when_disabled: false },
        label: Some("Pi in Third-Party Harnesses"),
        copies: DeclaredFirstPayload,
    }
    Codex => "codex" {
        app: Some(App::Codex),
        setting: IngestSetting::Own { stopped_when_disabled: true },
        label: Some("Codex"),
        copies: None,
    }
    OpenCode => "opencode" {
        app: Some(App::OpenCode),
        setting: IngestSetting::Own { stopped_when_disabled: true },
        label: Some("OpenCode"),
        copies: CreationTime,
    }
    OpenCodeThalamus => "opencode-thalamus" {
        app: Some(App::OpenCode),
        setting: IngestSetting::Own { stopped_when_disabled: false },
        label: Some("OpenCode in Third-Party Harnesses"),
        copies: DeclaredCutoff,
    }
    ThalamusPayer => "thalamus-payer" {
        app: None,
        setting: IngestSetting::Own { stopped_when_disabled: false },
        label: Some("Third-Party Harnesses"),
        copies: None,
    }
    Pi => "pi" {
        app: Some(App::Pi),
        setting: IngestSetting::Own { stopped_when_disabled: true },
        label: Some("Pi"),
        copies: RankedFork,
    }
    Gemini => "gemini" {
        app: Some(App::Gemini),
        setting: IngestSetting::Own { stopped_when_disabled: true },
        label: Some("Gemini CLI"),
        copies: None,
    }
    Goose => "goose" {
        app: Some(App::Goose),
        setting: IngestSetting::Own { stopped_when_disabled: true },
        label: Some("Goose"),
        copies: None,
    }
    OhMyPi => "omp" {
        app: Some(App::OhMyPi),
        setting: IngestSetting::Own { stopped_when_disabled: true },
        label: Some("Oh My Pi"),
        copies: ResponseId,
    }
    Kimi => "kimi" {
        app: Some(App::Kimi),
        setting: IngestSetting::Own { stopped_when_disabled: true },
        label: Some("Kimi"),
        copies: MessageId,
    }
    ModelRunner => "broca" {
        app: Some(App::ModelRunner),
        setting: IngestSetting::Own { stopped_when_disabled: false },
        label: Some("Model Runner"),
        copies: None,
    }
    Colliculus => "colliculus" {
        app: None,
        setting: IngestSetting::Own { stopped_when_disabled: false },
        label: Some("Voice and Media"),
        copies: None,
    }
    OpenCodeV2 => "opencode-v2" {
        app: Some(App::OpenCode),
        setting: IngestSetting::Shared(Source::OpenCode),
        label: Some("OpenCode 2"),
        copies: CreationTime,
    }
}

impl Source {
    pub const fn setting_source(self) -> Self {
        match self.rules().setting {
            IngestSetting::Own { .. } => self,
            IngestSetting::Shared(source) => source.setting_source(),
        }
    }

    pub const fn stopped_when_disabled(self) -> bool {
        match self.rules().setting {
            IngestSetting::Own {
                stopped_when_disabled,
            } => stopped_when_disabled,
            IngestSetting::Shared(source) => source.stopped_when_disabled(),
        }
    }

    /// Source IDs shown as an app and/or as a module in a health diagnostic.
    /// OpenCode 2 keeps its own app ID here despite sharing an ingest setting.
    pub fn diagnostic_names(self) -> (Option<&'static str>, Option<&'static str>) {
        const THALAMUS: &str = "thalamus-harness";
        let rules = self.rules();
        match self {
            Self::ModelRunner | Self::Colliculus => (None, Some(rules.key)),
            Self::ThalamusPayer => (None, Some(THALAMUS)),
            Self::ClaudeCodeThalamus | Self::PiThalamus | Self::OpenCodeThalamus => {
                (rules.key.strip_suffix("-thalamus"), Some(THALAMUS))
            }
            Self::ClaudeCode
            | Self::Codex
            | Self::OpenCode
            | Self::Pi
            | Self::Gemini
            | Self::Goose
            | Self::OhMyPi
            | Self::Kimi
            | Self::OpenCodeV2 => (Some(rules.key), None),
        }
    }
}

/// A key absent from the source table is still its own ingest key.
pub fn ingest_key(key: &str) -> &str {
    Source::from_key(key).map_or(key, |source| source.setting_source().rules().key)
}

pub fn display_name(key: &str) -> &str {
    Source::from_key(key)
        .and_then(|source| source.rules().label)
        .unwrap_or(key)
}

const fn setting_keys<const N: usize>(local_only: bool) -> [&'static str; N] {
    let mut keys = [""; N];
    let mut count = 0;
    let mut index = 0;
    while index < Source::ALL.len() {
        let rules = Source::ALL[index].rules();
        if let IngestSetting::Own {
            stopped_when_disabled,
        } = rules.setting
        {
            if !local_only || stopped_when_disabled {
                keys[count] = rules.key;
                count += 1;
            }
        }
        index += 1;
    }
    assert!(count == N);
    keys
}

pub const INGEST_SOURCES: [&str; 14] = setting_keys(false);
pub const APP_SOURCES: [&str; 8] = setting_keys(true);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::side_calls::side_call_sql;

    #[test]
    fn app_rules_pin_producer_lineage_and_unmanaged_names() {
        use App::*;
        let expected = [
            (ClaudeCode, "claude-code", None, Lineage::None, true),
            (Codex, "codex", None, Lineage::Session, true),
            (
                OpenCode,
                "opencode",
                Some("opencode-v2"),
                Lineage::None,
                true,
            ),
            (Pi, "pi", None, Lineage::None, true),
            (Gemini, "gemini", None, Lineage::Session, true),
            (Goose, "goose", None, Lineage::Session, true),
            (OhMyPi, "omp", None, Lineage::Session, true),
            (Kimi, "kimi", None, Lineage::Session, true),
            (
                Antigravity,
                "thalamus-harness",
                None,
                Lineage::PayerSession,
                false,
            ),
            (ModelRunner, "broca", None, Lineage::Mapper, false),
        ];
        assert_eq!(App::ALL, expected.map(|row| row.0));
        for (app, producer, alias, lineage, unmanaged) in expected {
            let rules = app.rules();
            assert_eq!(rules.producer, producer, "{app:?}");
            assert_eq!(rules.saved_alias, alias, "{app:?}");
            assert_eq!(rules.lineage, lineage, "{app:?}");
            assert_eq!(rules.unmanaged, unmanaged, "{app:?}");
            assert_eq!(
                App::from_recorded_call(producer, None, None),
                (app != Antigravity).then_some(app),
            );
        }
        assert_eq!(
            UNMANAGED_PRODUCERS,
            [
                "claude-code",
                "codex",
                "opencode",
                "opencode-v2",
                "pi",
                "gemini",
                "goose",
                "omp",
                "kimi",
            ]
        );
        assert_eq!(
            unmanaged_producers_sql!(),
            "'claude-code','codex','opencode','opencode-v2','pi','gemini','goose','omp','kimi'",
        );
    }

    #[test]
    fn app_rules_keep_chat_payer_and_producer_roles_separate() {
        use App::*;
        use ChatReference::Thalamus;

        let chat = |app: &App| app.rules().chat.map(|reference| (*app, reference));
        assert!(App::ALL.iter().filter_map(chat).eq([
            (ClaudeCode, Thalamus("claude-code")),
            (OpenCode, Thalamus("opencode2")),
            (Pi, Thalamus("pi")),
            (Antigravity, Thalamus("antigravity")),
            (ModelRunner, ChatReference::ModelRunner("broca")),
        ]));

        let payer = |app: &App| {
            app.rules()
                .payer
                .map(|payer| (*app, payer.name, payer.main))
        };
        let payer_apps = [
            (ClaudeCode, "claude-code", PayerMain::Transcript),
            (OpenCode, "opencode", PayerMain::Transcript),
            (Pi, "pi", PayerMain::Transcript),
            (Antigravity, "antigravity", PayerMain::Rowless),
        ];
        assert!(App::ALL.iter().filter_map(payer).eq(payer_apps));
        for (app, name, _) in payer_apps {
            assert_eq!(App::from_payer_name(name), Some(app));
        }
        for wrong_role in [
            "opencode-v2",
            "opencode2",
            "broca",
            "goose",
            "thalamus-harness",
            "unknown",
        ] {
            assert_eq!(App::from_payer_name(wrong_role), None, "{wrong_role}");
        }

        for producer in [
            "thalamus-harness",
            "antigravity",
            "opencode-v2",
            "opencode2",
            "unknown",
        ] {
            for harness in [
                None,
                Some("antigravity"),
                Some("pi"),
                Some("claude-code"),
                Some("opencode"),
            ] {
                for kind in [None, Some("main"), Some("title"), Some("compaction_hook")] {
                    let expected = (producer == "thalamus-harness"
                        && harness == Some("antigravity")
                        && kind == Some("main"))
                    .then_some(Antigravity);
                    assert_eq!(App::from_recorded_call(producer, harness, kind), expected);
                }
            }
        }
    }

    #[test]
    fn app_rules_pin_cache_names_step_policies_and_sql_order() {
        use App::*;
        use CacheScope::*;
        use StepPolicy::{All, ExcludeSideCalls, PayerMain, WholeAttempts};

        let expected = [
            (
                ClaudeCode,
                Some(("claude-code", LiveAndHistory)),
                ExcludeSideCalls(&["*:advisor:*", "*:compaction:*"]),
            ),
            (Codex, Some(("codex", LiveAndHistory)), All),
            (
                OpenCode,
                Some(("opencode", LiveAndHistory)),
                ExcludeSideCalls(&["compaction:*"]),
            ),
            (
                Pi,
                Some(("pi", LiveAndHistory)),
                ExcludeSideCalls(&["pi:operation:*"]),
            ),
            (Gemini, Some(("gemini", LiveAndHistory)), All),
            (Goose, None, StepPolicy::None),
            (
                OhMyPi,
                Some(("omp", LiveAndHistory)),
                ExcludeSideCalls(&["omp:operation:*"]),
            ),
            (
                Kimi,
                Some(("kimi", LiveAndHistory)),
                ExcludeSideCalls(&["kimi:operation:*"]),
            ),
            (
                Antigravity,
                Some(("antigravity", LiveAndHistory)),
                PayerMain,
            ),
            (ModelRunner, Some(("broca", HistoryOnly)), WholeAttempts),
        ];
        assert_eq!(App::ALL, expected.map(|row| row.0));
        for (app, cache, steps) in expected {
            let rules = app.rules();
            assert_eq!(
                rules.cache.map(|rules| (rules.served_as, rules.scope)),
                cache,
                "{app:?}"
            );
            assert_eq!(rules.steps, steps, "{app:?}");
            if let Some((name, scope)) = cache {
                assert_eq!(
                    LIVE_CACHE_HARNESSES.contains(&name),
                    scope == LiveAndHistory
                );
                assert_eq!(
                    HISTORY_ONLY_CACHE_HARNESSES.contains(&name),
                    scope == HistoryOnly
                );
            }
        }
        assert_eq!(
            LIVE_CACHE_HARNESSES,
            [
                "antigravity",
                "claude-code",
                "codex",
                "gemini",
                "kimi",
                "omp",
                "opencode",
                "pi",
            ]
        );
        assert_eq!(HISTORY_ONLY_CACHE_HARNESSES, ["broca"]);
        assert_eq!(
            live_cache_producers_sql!(),
            "('claude-code','codex','gemini','kimi','omp','opencode','pi')"
        );
        assert_eq!(
            side_call_sql!("e"),
            concat!(
                "(0 OR +e.producer='opencode' AND +e.producer_ref GLOB 'compaction:*'",
                " OR +e.producer='pi' AND +e.producer_ref GLOB 'pi:operation:*'",
                " OR +e.producer='omp' AND +e.producer_ref GLOB 'omp:operation:*'",
                " OR +e.producer='kimi' AND +e.producer_ref GLOB 'kimi:operation:*'",
                " OR +e.producer='claude-code' AND +e.producer_ref GLOB '*:advisor:*'",
                " OR +e.producer='claude-code' AND +e.producer_ref GLOB '*:compaction:*')",
            )
        );
    }

    #[test]
    fn app_rules_pin_source_keys_owners_settings_labels_and_copy_policies() {
        use CopyPolicy as Copy;
        use Source::*;

        let expected = [
            (
                ClaudeCode,
                "claude-code",
                Some(App::ClaudeCode),
                true,
                "Claude Code",
                Copy::RecordedReference,
            ),
            (
                ClaudeCodeThalamus,
                "claude-code-thalamus",
                Some(App::ClaudeCode),
                false,
                "Claude Code in Third-Party Harnesses",
                Copy::DeclaredEventId,
            ),
            (
                PiThalamus,
                "pi-thalamus",
                Some(App::Pi),
                false,
                "Pi in Third-Party Harnesses",
                Copy::DeclaredFirstPayload,
            ),
            (Codex, "codex", Some(App::Codex), true, "Codex", Copy::None),
            (
                OpenCode,
                "opencode",
                Some(App::OpenCode),
                true,
                "OpenCode",
                Copy::CreationTime,
            ),
            (
                OpenCodeThalamus,
                "opencode-thalamus",
                Some(App::OpenCode),
                false,
                "OpenCode in Third-Party Harnesses",
                Copy::DeclaredCutoff,
            ),
            (
                ThalamusPayer,
                "thalamus-payer",
                None,
                false,
                "Third-Party Harnesses",
                Copy::None,
            ),
            (Pi, "pi", Some(App::Pi), true, "Pi", Copy::RankedFork),
            (
                Gemini,
                "gemini",
                Some(App::Gemini),
                true,
                "Gemini CLI",
                Copy::None,
            ),
            (Goose, "goose", Some(App::Goose), true, "Goose", Copy::None),
            (
                OhMyPi,
                "omp",
                Some(App::OhMyPi),
                true,
                "Oh My Pi",
                Copy::ResponseId,
            ),
            (Kimi, "kimi", Some(App::Kimi), true, "Kimi", Copy::MessageId),
            (
                ModelRunner,
                "broca",
                Some(App::ModelRunner),
                false,
                "Model Runner",
                Copy::None,
            ),
            (
                Colliculus,
                "colliculus",
                None,
                false,
                "Voice and Media",
                Copy::None,
            ),
            (
                OpenCodeV2,
                "opencode-v2",
                Some(App::OpenCode),
                true,
                "OpenCode 2",
                Copy::CreationTime,
            ),
        ];
        assert_eq!(Source::ALL, expected.map(|row| row.0));
        for (source, key, app, stopped, label, copies) in expected {
            let (setting, governing_key) = if source == OpenCodeV2 {
                (IngestSetting::Shared(OpenCode), "opencode")
            } else {
                (
                    IngestSetting::Own {
                        stopped_when_disabled: stopped,
                    },
                    key,
                )
            };
            assert_eq!(Source::from_key(key), Some(source));
            assert_eq!(
                *source.rules(),
                SourceRules {
                    key,
                    app,
                    setting,
                    label: Some(label),
                    copies
                }
            );
            assert_eq!(source.stopped_when_disabled(), stopped, "{key}");
            assert_eq!(ingest_key(key), governing_key);
            assert_eq!(display_name(key), label);
        }
        assert_eq!(
            INGEST_SOURCES,
            expected[..14]
                .iter()
                .map(|row| row.1)
                .collect::<Vec<_>>()
                .as_slice()
        );
        assert_eq!(
            APP_SOURCES,
            [
                "claude-code",
                "codex",
                "opencode",
                "pi",
                "gemini",
                "goose",
                "omp",
                "kimi"
            ]
        );
        for key in [
            "opencode2",
            "antigravity",
            "thalamus-harness",
            "unknown-reader",
        ] {
            assert_eq!(Source::from_key(key), None);
            assert_eq!(ingest_key(key), key);
            assert_eq!(display_name(key), key);
            assert!(!APP_SOURCES.contains(&key));
            assert!(!INGEST_SOURCES.contains(&key));
        }
    }
}
