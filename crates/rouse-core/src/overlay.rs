//! Типизированный секционный оверлей конфигурации [`ConfigOverlay`] поверх локального конфига агента.
//!
//! Оверлей передаётся через Control plane внутри `RuntimeSnapshot` (поле `overlay` появится в PR-6)
//! и не содержит секретов, URL с учётными данными или путей к каталогам WAL/кэша. Никакого
//! рекурсивного JSON deep-merge не выполняется: применяются только явно объявленные плоские поля.
//!
//! Семантика значений однозначна: `None` у поля или секции означает «оставить значение локальной
//! базы без изменений», `Some(v)` — «переопределить значением `v`». Пустой оверлей сериализуется
//! ровно как `{}` и не оставляет следов в canonical JSON при `overlay: None` во внешней структуре.

use serde::{Deserialize, Serialize};
use std::net::SocketAddr;

/// Секционный оверлей конфигурации агента, публикуемый через Control plane.
///
/// Каждая секция верхнего уровня опциональна: `None` означает, что соответствующие параметры
/// берутся из локального базового конфига агента. Поле `listen_http` типизировано как
/// [`SocketAddr`], поэтому синтаксически невалидный адрес или порт отклоняется ещё на этапе
/// десериализации serde (дополнительный метод `validate` не требуется).
///
/// На живом процессе `listen_http` считается startup-only параметром: новое значение вступает
/// в силу при рестарте агента (чтение восстановленного снапшота до `bind`), без перебиндирования
/// сокета в работающем процессе. Поля [`BatchingOverlay`] являются горячими (применяются без
/// рестарта, когда это поддерживает цикл доставки).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct ConfigOverlay {
    /// Оверлей горячих флагов батчинга; `None` — не менять настройки батчинга базы.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batching: Option<BatchingOverlay>,
    /// Адрес HTTP ingress; `Some` заменяет базовый `listen_http` (при рестарте), `None` — оставляет базовый.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub listen_http: Option<SocketAddr>,
}

impl ConfigOverlay {
    /// Возвращает эффективную пару флагов `(drop_missing_table, drop_missing_column)` с учётом базы.
    ///
    /// Если секция `batching` отсутствует (`None`), возвращаются базовые значения без изменений;
    /// если секция присутствует — применяется [`BatchingOverlay::effective_drop_missing`].
    pub fn effective_drop_missing(&self, base_table: bool, base_column: bool) -> (bool, bool) {
        match &self.batching {
            Some(batching) => batching.effective_drop_missing(base_table, base_column),
            None => (base_table, base_column),
        }
    }

    /// Возвращает эффективный `listen_http`: `Some` из оверлея либо переданный базовый адрес.
    pub fn effective_listen_http(&self, base: SocketAddr) -> SocketAddr {
        self.listen_http.unwrap_or(base)
    }
}

/// Оверлей горячих флагов батчинга (удаление отсутствующих в ClickHouse таблиц и колонок).
///
/// Секция содержит только горячие булевы флаги — пороги склейки батчей (`max_rows`, `max_bytes`,
/// `max_wait_ms`, `max_buffered_bytes`) сюда намеренно не входят и остаются локальными.
/// Формула применения для каждого поля независимо: `field.unwrap_or(base_field)` —
/// `None` оставляет локальное значение базы, `Some(v)` заменяет его на `v`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct BatchingOverlay {
    /// Удалять ли таблицу при ошибке «таблица не найдена»; `None` — наследовать базовое значение.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drop_missing_table: Option<bool>,
    /// Удалять ли колонку при ошибке «колонка не найдена»; `None` — наследовать базовое значение.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drop_missing_column: Option<bool>,
}

impl BatchingOverlay {
    /// Вычисляет эффективные флаги `(drop_missing_table, drop_missing_column)` поверх базовых значений.
    pub fn effective_drop_missing(&self, base_table: bool, base_column: bool) -> (bool, bool) {
        (
            self.drop_missing_table.unwrap_or(base_table),
            self.drop_missing_column.unwrap_or(base_column),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_json_deserializes_to_default_and_serializes_to_empty_object() {
        let parsed: ConfigOverlay =
            serde_json::from_str("{}").expect("пустой JSON должен парситься");
        assert_eq!(parsed, ConfigOverlay::default());
        assert!(parsed.batching.is_none());
        assert!(parsed.listen_http.is_none());
        assert_eq!(
            serde_json::to_vec(&ConfigOverlay::default()).expect("сериализация default"),
            b"{}"
        );
    }

    #[test]
    fn partial_overlay_omits_null_fields_and_round_trips_byte_for_byte() {
        let overlay = ConfigOverlay {
            batching: Some(BatchingOverlay {
                drop_missing_table: Some(false),
                drop_missing_column: None,
            }),
            listen_http: None,
        };
        let bytes = serde_json::to_vec(&overlay).expect("сериализация overlay");
        let text = String::from_utf8(bytes.clone()).expect("utf8");
        assert!(!text.contains("null"), "не должно быть null-ключей: {text}");
        assert!(!text.contains("listen_http"));
        assert!(!text.contains("drop_missing_column"));

        let decoded: ConfigOverlay = serde_json::from_str(&text).expect("обратная десериализация");
        assert_eq!(decoded, overlay);
        assert_eq!(
            serde_json::to_vec(&decoded).expect("повторная сериализация"),
            bytes
        );

        let listen: ConfigOverlay = serde_json::from_str(r#"{"listen_http":"127.0.0.1:0"}"#)
            .expect("порт 0 допустим для SocketAddr");
        assert_eq!(
            listen.listen_http,
            Some("127.0.0.1:0".parse().expect("SocketAddr"))
        );
    }

    #[test]
    fn effective_helpers_follow_none_inherit_some_override() {
        assert_eq!(
            BatchingOverlay {
                drop_missing_table: Some(false),
                drop_missing_column: None,
            }
            .effective_drop_missing(true, true),
            (false, true)
        );
        assert_eq!(
            BatchingOverlay::default().effective_drop_missing(false, true),
            (false, true)
        );

        let only_batching = ConfigOverlay {
            batching: Some(BatchingOverlay {
                drop_missing_table: Some(false),
                drop_missing_column: None,
            }),
            listen_http: None,
        };
        assert_eq!(
            only_batching.effective_drop_missing(true, true),
            (false, true)
        );

        let empty = ConfigOverlay::default();
        assert_eq!(empty.effective_drop_missing(true, true), (true, true));
        assert_eq!(empty.effective_drop_missing(false, false), (false, false));
        let base_addr: SocketAddr = "127.0.0.1:13380".parse().expect("SocketAddr");
        assert_eq!(empty.effective_listen_http(base_addr), base_addr);

        let with_addr = ConfigOverlay {
            listen_http: Some("0.0.0.0:13381".parse().expect("SocketAddr")),
            ..ConfigOverlay::default()
        };
        assert_eq!(
            with_addr.effective_listen_http(base_addr),
            "0.0.0.0:13381".parse().expect("SocketAddr")
        );
    }

    #[test]
    fn invalid_listen_http_is_rejected_by_serde() {
        for bad in [
            r#"{"listen_http":"не-адрес"}"#,
            r#"{"listen_http":"127.0.0.1:99999"}"#,
            r#"{"listen_http":""}"#,
            r#"{"listen_http":"localhost:13380"}"#,
        ] {
            assert!(
                serde_json::from_str::<ConfigOverlay>(bad).is_err(),
                "ожидалась ошибка для {bad}"
            );
        }
        for good in [
            r#"{"listen_http":"127.0.0.1:0"}"#,
            r#"{"listen_http":"[::1]:13380"}"#,
        ] {
            assert!(
                serde_json::from_str::<ConfigOverlay>(good).is_ok(),
                "ожидался Ok для {good}"
            );
        }
    }
}
