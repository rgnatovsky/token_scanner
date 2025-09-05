use crate::crypto_hook::{crypto_hook, CryptoEvent};
use crate::model_cfg::TokenScannerConfig;
use crate::outputs::OuputEvent;
use std::thread::sleep;
use std::time::{Duration, Instant};
use titanrt::connector::features::reqwest::connector::ReqwestConnector;
use titanrt::connector::features::reqwest::rate_limiter::RateLimitContext;
use titanrt::connector::features::reqwest::stream::actions::{ReqwestAction, Url};
use titanrt::connector::features::reqwest::stream::descriptor::ReqwestStreamDescriptor;
use titanrt::connector::{BaseConnector, Stream};
use titanrt::control::inputs::InputMeta;
use titanrt::io::mpmc::MpmcSender;
use titanrt::io::ringbuffer::{RingReceiver, RingSender};
use titanrt::model::{
    BaseModel, ExecutionResult, NullEvent, NullModelCtx, Output, StopKind, StopState,
};
use titanrt::prelude::BaseTx;
use titanrt::utils::{CancelToken, NullState};

pub struct TokenScannerModel {
    reqwest_stream: Stream<RingSender<ReqwestAction>, RingReceiver<CryptoEvent>, NullState>, // держим стрим для отправки http запросов и вызова хука
    output_tx: MpmcSender<Output<OuputEvent>>, // держим отправителя для отправки внутренний событий в вызывающий код
}

impl BaseModel for TokenScannerModel {
    type Config = TokenScannerConfig; // тип конфига
    type OutputTx = MpmcSender<Output<OuputEvent>>; // указываем имплементацию трансмиссии
    type OutputEvent = OuputEvent; // событие трансмиссии
    type Event = NullEvent; // не шлем события в модель
    type Ctx = NullModelCtx; // не используем контекст

    fn initialize(
        _ctx: Self::Ctx,
        config: Self::Config,
        reserved_core_id: Option<usize>,
        output_tx: Self::OutputTx,
        cancel_token: CancelToken,
    ) -> anyhow::Result<Self> {
        // инитим коннектор (могли бы и закрепить его в структуре, чтобы можно было всегда заново создать стрим или еще один)
        let mut conn = ReqwestConnector::init(
            config.reqwest_conn,               // вынесем конфиг коннектора в модельный конфиг
            cancel_token.new_child(), // модельный токен будет родителем, если отменим стрим, то модель останется
            reserved_core_id.map(|c| vec![c]), // укажем зарезервированное ядро
        )?;

        // для ясности:
        // let mut desc = ReqwestStreamDescriptor {
        //     max_hook_calls_at_once: 10, // максимальное количество вызовов хуков в одной итерации (по сути, сколько дреним ответов за раз)
        //     wait_async_tasks_us: 0, // сколько даем поспать токио рантайма - основное место для джиттера
        //     max_pending_actions: None, // максимальное количество команд, которые стрим держит необработанными в очереди
        //     max_pending_events: None, // максимальное количество событий, которые модель держит необработанными в очереди
        //     core_pick_policy: Some(CorePickPolicy::Specific(2)), // привяжем поток стрима на отдельное ядро процессора
        //     rate_limits: config.reqwest_rate_limits.clone(),
        // };

        // короче:
        let mut desc = ReqwestStreamDescriptor::low_latency();

        for rl_cfg in config.reqwest_rate_limits.iter() {
            desc.add_rate_limit(rl_cfg.clone());
        }

        // наконец, спавним стрим в отдельном потоке через коннектор
        // передаем объем дескриптора и кастомный модельный hook, реализуемый в другом месте
        let reqwest_stream = conn.spawn_stream(desc, crypto_hook)?;

        // ждем пока стрим не запуститься
        // например, могли накосячить с конфигом и стрим не запустился
        let deadline = Instant::now() + Duration::from_secs(10);

        while !reqwest_stream.is_healthy() {
            if Instant::now() >= deadline {
                return Err(anyhow::anyhow!(
                    "stream didn't become healthy within 10 seconds",
                ));
            }
            sleep(Duration::from_secs(1));
        }

        Ok(Self {
            output_tx,
            reqwest_stream,
        })
    }

    fn execute(&mut self) -> ExecutionResult {
        let events = self.reqwest_stream.drain_max(); // полностью осушаем ресивер

        for event in events {
            tracing::debug!("got event: {:?}", event);
        }

        if self.reqwest_stream.is_healthy() {
            // экшены детерминируются реализацией стрима, поэтому юзаем то, что нам дают (или сами реализуем стрим)

            // здесь имеется в виду, что мы билдим GET запрос, передаем рл контекст, чтобы можно было отыскать конфигурацию рейт лимитера
            let action = ReqwestAction::get(
                Url::parse(
                    "https://api.bybit.com/v5/market/orderbook?category=spot&symbol=BTCUSDT",
                )
                .unwrap(),
            )
            .rl_ctx(RateLimitContext::new("bybit"))
            .build();

            // и просто отправляем экшен в стрим, чтобы в ответ на него получить событие в нашем хуке
            match self.reqwest_stream.try_send(action) {
                Ok(()) => {}
                Err(e) => {
                    tracing::error!("error sending reqwest action: {}", e);
                }
            }
        }

        ExecutionResult::Relax
    }

    // мы не шлем в модель извне никаких событий (могли бы через объект рантайма)
    fn on_event(&mut self, event: Self::Event, meta: Option<InputMeta>) {
        unimplemented!()
    }

    // останавливаемся сразу
    fn stop(&mut self, kind: StopKind) -> StopState {
        // StopState::InProgress
        StopState::Done
    }

    // не релоадим конфиги на лету
    fn hot_reload(&mut self, config: &Self::Config) -> anyhow::Result<()> {
        unimplemented!()
    }
}
