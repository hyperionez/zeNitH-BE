#![allow(dead_code)]

use std::collections::{BTreeMap, VecDeque};
use std::str::FromStr;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Mutex;
use std::time::Duration;

use chrono::{DateTime, TimeZone, Utc};
use ledger_app::{
    record_event, update_settings, AppError, Clock, DatabaseClass, EventDraft, FinishReason,
    HourlyClose, InMemoryCategoryStore, InMemoryLedgerStore, InMemoryLlmStore, InMemoryPriceStore,
    InMemoryReconciliationStore, InMemorySettingsStore, LedgerStore, LlmAccess, LlmBillingTier,
    LlmClient, LlmClientError, LlmErrorKind, LlmModels, LlmPart, LlmRequest, LlmResponse,
    LlmRuntime, LlmUsage, NoKnowledgeSearch, PriceStore, ProposalSource, SaltSource, Settings,
    Sleeper, ToolCapabilities, ToolDispatcher,
};
use ledger_core::EventType;
use ledger_hash::Hash;
use rust_decimal::Decimal;
use serde_json::Value;

pub struct FixedClock(pub DateTime<Utc>);

impl Clock for FixedClock {
    fn now(&self) -> DateTime<Utc> {
        self.0
    }
}

#[derive(Default)]
pub struct CounterSalt(AtomicU8);

impl SaltSource for CounterSalt {
    fn next_salt(&self) -> Result<Hash, AppError> {
        Ok([self.0.fetch_add(1, Ordering::SeqCst).wrapping_add(1); 32])
    }
}

#[derive(Default)]
pub struct FakeSleeper {
    pub waits: Mutex<Vec<Duration>>,
}

impl FakeSleeper {
    pub fn waits(&self) -> Vec<Duration> {
        self.waits
            .lock()
            .unwrap_or_else(|error| panic!("{error:?}"))
            .clone()
    }
}

impl Sleeper for FakeSleeper {
    async fn sleep(&self, duration: Duration) {
        self.waits
            .lock()
            .unwrap_or_else(|error| panic!("{error:?}"))
            .push(duration);
    }
}

#[derive(Default)]
pub struct FakeLlmClient {
    script: Mutex<VecDeque<Result<LlmResponse, LlmClientError>>>,
    requests: Mutex<Vec<LlmRequest>>,
}

impl FakeLlmClient {
    pub fn scripted(responses: Vec<Result<LlmResponse, LlmClientError>>) -> Self {
        Self {
            script: Mutex::new(responses.into()),
            requests: Mutex::default(),
        }
    }

    pub fn push(&self, response: Result<LlmResponse, LlmClientError>) {
        self.script
            .lock()
            .unwrap_or_else(|error| panic!("{error:?}"))
            .push_back(response);
    }

    pub fn requests(&self) -> Vec<LlmRequest> {
        self.requests
            .lock()
            .unwrap_or_else(|error| panic!("{error:?}"))
            .clone()
    }

    pub fn call_count(&self) -> usize {
        self.requests
            .lock()
            .unwrap_or_else(|error| panic!("{error:?}"))
            .len()
    }
}

impl LlmClient for FakeLlmClient {
    fn provider_name(&self) -> &'static str {
        "fake"
    }

    async fn generate(&self, request: &LlmRequest) -> Result<LlmResponse, LlmClientError> {
        self.requests
            .lock()
            .unwrap_or_else(|error| panic!("{error:?}"))
            .push(request.clone());
        self.script
            .lock()
            .unwrap_or_else(|error| panic!("{error:?}"))
            .pop_front()
            .unwrap_or_else(|| {
                Err(LlmClientError::new(
                    LlmErrorKind::Malformed,
                    "script exhausted",
                ))
            })
    }
}

pub fn response(parts: Vec<LlmPart>) -> Result<LlmResponse, LlmClientError> {
    Ok(LlmResponse {
        model: "fake-model".to_string(),
        parts,
        usage: LlmUsage {
            input_tokens: 100,
            output_tokens: 20,
            cache_read_tokens: None,
            cache_write_tokens: None,
        },
        finish_reason: FinishReason::Stop,
    })
}

pub fn text_response(text: &str) -> Result<LlmResponse, LlmClientError> {
    response(vec![LlmPart::Text(text.to_string())])
}

pub fn json_response(value: Value) -> Result<LlmResponse, LlmClientError> {
    text_response(&value.to_string())
}

pub fn tool_call(call_id: &str, name: &str, arguments: Value) -> LlmPart {
    LlmPart::ToolCall {
        call_id: call_id.to_string(),
        name: name.to_string(),
        arguments,
    }
}

pub fn decimal(text: &str) -> Decimal {
    Decimal::from_str(text).unwrap_or_else(|error| panic!("{error:?}"))
}

pub fn now() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 7, 10, 12, 30, 0)
        .single()
        .unwrap_or_else(|| panic!("nilai kosong"))
}

pub fn day(day_of_month: u32, hour: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 7, day_of_month, hour, 0, 0)
        .single()
        .unwrap_or_else(|| panic!("nilai kosong"))
}

pub fn demo_access() -> LlmAccess {
    LlmAccess {
        database_class: DatabaseClass::Demo,
        billing_tier: LlmBillingTier::Free,
    }
}

pub fn models() -> LlmModels {
    LlmModels {
        model: "main-model".to_string(),
        fast_model: "fast-model".to_string(),
        effort: Some("low".to_string()),
    }
}

pub struct Portfolio {
    pub ledger: InMemoryLedgerStore,
    pub prices: InMemoryPriceStore,
    pub settings: InMemorySettingsStore,
    pub categories: InMemoryCategoryStore,
    pub reconciliation: InMemoryReconciliationStore,
    pub llm: InMemoryLlmStore,
    pub clock: FixedClock,
    pub salts: CounterSalt,
}

fn event(
    event_type: EventType,
    asset: Option<&str>,
    quantity: Option<&str>,
    price: Option<&str>,
    amount: &str,
    occurred_at: DateTime<Utc>,
) -> EventDraft {
    EventDraft {
        event_type,
        asset: asset.map(str::to_string),
        quantity: quantity.map(decimal),
        price_usd: price.map(decimal),
        amount_usd: decimal(amount),
        fee_usd: Decimal::ZERO,
        note: None,
        reverses_seq: None,
        occurred_at,
        source: "manual".to_string(),
        to_asset: None,
        to_quantity: None,
    }
}

impl Portfolio {
    pub async fn seeded() -> Self {
        let portfolio = Self {
            ledger: InMemoryLedgerStore::default(),
            prices: InMemoryPriceStore::default(),
            settings: InMemorySettingsStore::default(),
            categories: InMemoryCategoryStore::default(),
            reconciliation: InMemoryReconciliationStore::default(),
            llm: InMemoryLlmStore::default(),
            clock: FixedClock(now()),
            salts: CounterSalt::default(),
        };
        for draft in [
            event(EventType::Deposit, None, None, None, "2000", day(1, 9)),
            event(
                EventType::Buy,
                Some("ABC"),
                Some("4"),
                Some("200"),
                "800",
                day(2, 9),
            ),
            event(
                EventType::Buy,
                Some("XYZ"),
                Some("100"),
                Some("2"),
                "200",
                day(3, 9),
            ),
        ] {
            portfolio.record(draft).await;
        }
        portfolio.set_close("ABC", day(10, 11), "250").await;
        portfolio.set_close("XYZ", day(10, 11), "3").await;
        portfolio.set_close("BTC", day(10, 11), "50000").await;
        portfolio.set_targets(&[("ABC", "0.3")]).await;
        portfolio
    }

    pub async fn record(&self, draft: EventDraft) {
        record_event(&self.ledger, &self.clock, &self.salts, draft)
            .await
            .unwrap_or_else(|error| panic!("{error:?}"));
    }

    pub async fn tamper(&self) {
        self.ledger
            .append_batch_with(|stored| {
                let mut forged = stored
                    .last()
                    .cloned()
                    .unwrap_or_else(|| panic!("nilai kosong"));
                forged.event.seq += 1;
                forged.event.amount_usd += Decimal::ONE;
                Ok(vec![forged])
            })
            .await
            .unwrap_or_else(|error| panic!("{error:?}"));
    }

    pub async fn record_buy(&self, asset: &str, quantity: &str, price: &str) {
        let amount = (decimal(quantity) * decimal(price)).to_string();
        self.record(event(
            EventType::Buy,
            Some(asset),
            Some(quantity),
            Some(price),
            &amount,
            day(9, 9),
        ))
        .await;
    }

    pub async fn set_close(&self, asset: &str, hour_start: DateTime<Utc>, close: &str) {
        self.prices
            .insert_closes(
                asset,
                "binance",
                &[HourlyClose {
                    hour_start,
                    close: decimal(close),
                }],
            )
            .await
            .unwrap_or_else(|error| panic!("{error:?}"));
    }

    pub async fn set_targets(&self, targets: &[(&str, &str)]) {
        let settings = Settings {
            target_allocation: targets
                .iter()
                .map(|(asset, weight)| (asset.to_string(), decimal(weight)))
                .collect::<BTreeMap<_, _>>(),
            ..Settings::default()
        };
        update_settings(&self.settings, &settings)
            .await
            .unwrap_or_else(|error| panic!("{error:?}"));
    }

    pub fn dispatcher(
        &self,
        capabilities: ToolCapabilities,
        proposal_source: ProposalSource,
    ) -> ToolDispatcher<
        '_,
        InMemoryLedgerStore,
        InMemoryPriceStore,
        InMemorySettingsStore,
        InMemoryCategoryStore,
        InMemoryLedgerStore,
        FixedClock,
        InMemoryReconciliationStore,
        NoKnowledgeSearch,
    > {
        self.dispatcher_with_knowledge(&NoKnowledgeSearch, capabilities, proposal_source)
    }

    pub fn dispatcher_with_knowledge<'a, K>(
        &'a self,
        knowledge: &'a K,
        capabilities: ToolCapabilities,
        proposal_source: ProposalSource,
    ) -> ToolDispatcher<
        'a,
        InMemoryLedgerStore,
        InMemoryPriceStore,
        InMemorySettingsStore,
        InMemoryCategoryStore,
        InMemoryLedgerStore,
        FixedClock,
        InMemoryReconciliationStore,
        K,
    > {
        ToolDispatcher {
            ledger: &self.ledger,
            prices: &self.prices,
            settings: &self.settings,
            categories: &self.categories,
            proposals: &self.ledger,
            clock: &self.clock,
            reconciliation: &self.reconciliation,
            knowledge,
            capabilities,
            proposal_source,
        }
    }

    pub fn runtime<'a>(
        &'a self,
        client: &'a FakeLlmClient,
        sleeper: &'a FakeSleeper,
        access: LlmAccess,
    ) -> LlmRuntime<'a, FakeLlmClient, FakeSleeper, FixedClock, InMemoryLlmStore> {
        LlmRuntime {
            client,
            sleeper,
            clock: &self.clock,
            calls: &self.llm,
            access,
            models: models(),
        }
    }
}
