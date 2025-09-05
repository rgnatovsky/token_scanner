mod crypto_hook;
mod model;
mod model_cfg;
mod outputs;

use crate::model::TokenScannerModel;
use crate::model_cfg::TokenScannerConfig;
use crate::outputs::OuputEvent;
use anyhow::Context;
use config::Config;
use std::env;
use std::path::PathBuf;
use titanrt::config::RuntimeConfig;
use titanrt::io::mpmc::MpmcChannel;
use titanrt::model::{NullModelCtx, Output};
use titanrt::prelude::BaseRx;
use titanrt::runtime::Runtime;
use tracing::Level;

fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt().with_max_level(Level::INFO).init(); // подключаем банальный трейсинг

    let cfg = RuntimeConfig {
        init_model_on_start: true, // запускаем модель сразу до начала лупа (не посылаем команду Start)
        core_id: Some(1),          // пиним поток рантайма к ядру
        max_inputs_pending: Some(128), // до скольких элементов можно забить очередь, если не успеваем обработать (в рантайм можно отправлять входные события)
        max_inputs_drain: None, // сколько максимум дрейним на итерации входных событий (если None, то max_inputs_pending)
        stop_model_timeout: Some(5), // максимальное время ожидания модели для остановки внутри лупа
    };

    // вычисляем путь к файлу с конфигом
    let model_cfg_path = if let Some(path) = env::args().nth(1) {
        path
    } else {
        "./model_cfg".to_string()
    };

    // загружаем конфиг
    tracing::info!("Loading model config from: {}", model_cfg_path);
    let model_cfg = load_model_cfg(model_cfg_path)?;

    // модель будет отсылать события, которые мы будем прослушивать и сами предпринимать действия
    //  создаем канал взаимодействия между моделью и текущим потоком
    let (output_tx, mut output_rx) = MpmcChannel::unbounded::<Output<OuputEvent>>();

    // пока нам не нужен никакой контекст, все берем из конфига
    // юзаем удобный маркер из либы
    let model_ctx = NullModelCtx;

    // запускаем отдельный поток с рантаймом, где будет крутиться обслуживающий busy-loop и дергаться модель
    let _rt = Runtime::<TokenScannerModel>::spawn(cfg, model_ctx, model_cfg, output_tx)?;

    let mut outputs_count = 0;

    // принимаем от модели события и просто принтим их (здесь может быть сложная логика, например, для взаимодействия с бэком)
    loop {
        if outputs_count > 1000 {
            break Ok(());
        }

        while let Ok(output) = output_rx.try_recv() {
            tracing::info!("{:?}", output);
            outputs_count += 1;
        }

        // просто держим поток в течение 100 мс
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
}

// вспомогательная функция для загрузки конфига
fn load_model_cfg(path: String) -> anyhow::Result<TokenScannerConfig> {
    let cfg = Config::builder()
        .add_source(config::File::from(PathBuf::from(&path)))
        .build()
        .with_context(|| format!("failed to read model config from {path}"))?;

    let model: TokenScannerConfig = cfg
        .try_deserialize()
        .with_context(|| format!("failed to deserialize model config from {path}"))?;

    Ok(model)
}
