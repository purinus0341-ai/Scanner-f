//! Per-signal performance analytics for the Paper Trading portfolio.
//!
//! Stats are rebuilt from `paper_trades.csv` (the source of truth for every OPEN / TP / SL event),
//! so historical trades recorded before this feature existed are analyzed immediately and the
//! numbers stay consistent with portfolio resets (which delete the CSV).

use std::collections::HashMap;

use chrono::DateTime;

/// Aggregated performance of a group of closed trades (e.g. all `PRICE_PUMP` trades).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct GroupPerf {
    pub trades: u64,
    pub wins: u64,
    pub losses: u64,
    pub net_pnl: f64,
    pub gross_win: f64,
    pub gross_loss: f64,
}

impl GroupPerf {
    pub fn add(&mut self, net_pnl: f64) {
        self.trades += 1;
        if net_pnl >= 0.0 {
            self.wins += 1;
            self.gross_win += net_pnl;
        } else {
            self.losses += 1;
            self.gross_loss += -net_pnl;
        }
        self.net_pnl += net_pnl;
    }

    pub fn win_rate_pct(&self) -> f64 {
        if self.trades == 0 {
            0.0
        } else {
            self.wins as f64 / self.trades as f64 * 100.0
        }
    }

    /// Gross profit / gross loss. `None` when there are no losing trades.
    pub fn profit_factor(&self) -> Option<f64> {
        if self.gross_loss <= 1e-9 {
            None
        } else {
            Some(self.gross_win / self.gross_loss)
        }
    }

    pub fn avg_pnl(&self) -> f64 {
        if self.trades == 0 {
            0.0
        } else {
            self.net_pnl / self.trades as f64
        }
    }

    pub fn avg_win(&self) -> f64 {
        if self.wins == 0 {
            0.0
        } else {
            self.gross_win / self.wins as f64
        }
    }

    pub fn avg_loss(&self) -> f64 {
        if self.losses == 0 {
            0.0
        } else {
            self.gross_loss / self.losses as f64
        }
    }
}

/// Full per-signal breakdown of closed paper trades.
#[derive(Debug, Clone, Default)]
pub struct SignalStatsReport {
    pub total: GroupPerf,
    /// Each list is sorted worst → best by net PnL.
    pub by_signal: Vec<(String, GroupPerf)>,
    pub by_side: Vec<(String, GroupPerf)>,
    pub by_stars: Vec<(String, GroupPerf)>,
    pub by_timeframe: Vec<(String, GroupPerf)>,
    pub by_exit: Vec<(String, GroupPerf)>,
    pub by_strategy: Vec<(String, GroupPerf)>,
    pub by_symbol: Vec<(String, GroupPerf)>,
    /// Number of closed trades that reached TP1 at least once.
    pub reached_tp1: u64,
    /// Average holding time (minutes) of winning / losing trades, when timestamps parse.
    pub avg_hold_mins_win: Option<f64>,
    pub avg_hold_mins_loss: Option<f64>,
    /// Trades that were opened but are still running (not counted in stats).
    pub still_open: u64,
}

#[derive(Debug, Default)]
struct TradeAgg {
    symbol: String,
    side: String,
    stars: String,
    timeframe: String,
    signal: String,
    strategy: String,
    net_pnl: f64,
    opened_ts: Option<i64>,
    closed_ts: Option<i64>,
    exit_event: Option<String>,
    hit_tp1: bool,
}

fn parse_ts(raw: &str) -> Option<i64> {
    DateTime::parse_from_rfc3339(raw.trim())
        .ok()
        .map(|dt| dt.timestamp())
}

fn is_partial_or_open(event: &str) -> bool {
    matches!(event, "OPEN" | "TP1_PARTIAL" | "TP2_PARTIAL")
}

fn canonical_signal_key(raw: &str) -> String {
    match raw.trim().to_uppercase().as_str() {
        "PUMP" | "PRICE_PUMP" => "PRICE_PUMP".to_string(),
        "DUMP" | "PRICE_DUMP" => "PRICE_DUMP".to_string(),
        "VOL_SPIKE" | "VOLUME_SPIKE" => "VOLUME_SPIKE".to_string(),
        "RSI_OB" | "RSI_OVERBOUGHT" => "RSI_OVERBOUGHT".to_string(),
        "RSI_OS" | "RSI_OVERSOLD" => "RSI_OVERSOLD".to_string(),
        "EMA_BULL" | "EMA_BULL_CROSS" => "EMA_BULL_CROSS".to_string(),
        "EMA_BEAR" | "EMA_BEAR_CROSS" => "EMA_BEAR_CROSS".to_string(),
        "BB_UPPER" | "BB_UPPER_BREAK" => "BB_UPPER_BREAK".to_string(),
        "BB_LOWER" | "BB_LOWER_BREAK" => "BB_LOWER_BREAK".to_string(),
        "FUNDING" | "FUNDING_EXTREME" => "FUNDING_EXTREME".to_string(),
        "" => "UNKNOWN".to_string(),
        other => other.to_string(),
    }
}

fn sorted_groups(map: HashMap<String, GroupPerf>) -> Vec<(String, GroupPerf)> {
    let mut v: Vec<(String, GroupPerf)> = map.into_iter().collect();
    v.sort_by(|a, b| {
        a.1.net_pnl
            .partial_cmp(&b.1.net_pnl)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| a.0.cmp(&b.0))
    });
    v
}

/// Builds the per-signal report from raw `paper_trades.csv` content.
///
/// Net PnL per trade = sum of `net_pnl_usdt` across all its rows (OPEN fee + partial TPs + final exit),
/// which matches `realized_pnl_trade` used for the portfolio Win/Loss counters.
pub fn build_signal_stats_from_csv(content: &str) -> SignalStatsReport {
    let mut trades: HashMap<String, TradeAgg> = HashMap::new();
    let mut order: Vec<String> = Vec::new();

    for line in content.lines() {
        let cols: Vec<&str> = line.split(',').collect();
        if cols.len() < 16 || cols[1].trim() == "trade_id" {
            continue;
        }
        let trade_id = cols[1].trim().to_string();
        if trade_id.is_empty() {
            continue;
        }
        let event = cols[2].trim();
        let net = cols[15].trim().parse::<f64>().unwrap_or(0.0);
        let ts = parse_ts(cols[0]);

        let agg = trades.entry(trade_id.clone()).or_insert_with(|| {
            order.push(trade_id.clone());
            TradeAgg {
                symbol: cols[3].trim().to_string(),
                side: cols[4].trim().to_uppercase(),
                stars: cols[5].trim().to_string(),
                timeframe: cols[6].trim().to_string(),
                signal: cols[7].trim().to_string(),
                strategy: cols.get(19).map(|s| s.trim()).unwrap_or("").to_string(),
                ..Default::default()
            }
        });

        agg.net_pnl += net;
        match event {
            "OPEN" => agg.opened_ts = ts.or(agg.opened_ts),
            "TP1_PARTIAL" => agg.hit_tp1 = true,
            _ => {}
        }
        if !is_partial_or_open(event) {
            agg.exit_event = Some(event.to_string());
            agg.closed_ts = ts;
        }
    }

    let mut report = SignalStatsReport::default();
    let mut by_signal: HashMap<String, GroupPerf> = HashMap::new();
    let mut by_side: HashMap<String, GroupPerf> = HashMap::new();
    let mut by_stars: HashMap<String, GroupPerf> = HashMap::new();
    let mut by_tf: HashMap<String, GroupPerf> = HashMap::new();
    let mut by_exit: HashMap<String, GroupPerf> = HashMap::new();
    let mut by_strategy: HashMap<String, GroupPerf> = HashMap::new();
    let mut by_symbol: HashMap<String, GroupPerf> = HashMap::new();
    let (mut win_hold_sum, mut win_hold_n) = (0.0_f64, 0_u64);
    let (mut loss_hold_sum, mut loss_hold_n) = (0.0_f64, 0_u64);

    for id in &order {
        let t = &trades[id];
        let Some(exit) = &t.exit_event else {
            report.still_open += 1;
            continue;
        };
        let pnl = t.net_pnl;
        let or_unknown = |s: &str| if s.is_empty() { "UNKNOWN".to_string() } else { s.to_string() };

        report.total.add(pnl);
        by_signal.entry(canonical_signal_key(&t.signal)).or_default().add(pnl);
        by_side.entry(or_unknown(&t.side)).or_default().add(pnl);
        by_stars.entry(or_unknown(&t.stars)).or_default().add(pnl);
        by_tf.entry(or_unknown(&t.timeframe)).or_default().add(pnl);
        by_exit.entry(exit.clone()).or_default().add(pnl);
        by_strategy.entry(or_unknown(&t.strategy)).or_default().add(pnl);
        by_symbol.entry(or_unknown(&t.symbol)).or_default().add(pnl);
        if t.hit_tp1 {
            report.reached_tp1 += 1;
        }

        if let (Some(o), Some(c)) = (t.opened_ts, t.closed_ts) {
            if c >= o {
                let mins = (c - o) as f64 / 60.0;
                if pnl >= 0.0 {
                    win_hold_sum += mins;
                    win_hold_n += 1;
                } else {
                    loss_hold_sum += mins;
                    loss_hold_n += 1;
                }
            }
        }
    }

    report.by_signal = sorted_groups(by_signal);
    report.by_side = sorted_groups(by_side);
    report.by_stars = sorted_groups(by_stars);
    report.by_timeframe = sorted_groups(by_tf);
    report.by_exit = sorted_groups(by_exit);
    report.by_strategy = sorted_groups(by_strategy);
    report.by_symbol = sorted_groups(by_symbol);
    report.avg_hold_mins_win = (win_hold_n > 0).then(|| win_hold_sum / win_hold_n as f64);
    report.avg_hold_mins_loss = (loss_hold_n > 0).then(|| loss_hold_sum / loss_hold_n as f64);
    report
}

#[cfg(test)]
mod tests {
    use super::*;

    const HEADER: &str = "timestamp,trade_id,event,symbol,side,stars,timeframe,signal,entry_price,exec_price,closed_pct,margin_used,leverage,gross_pnl_usdt,fee_usdt,net_pnl_usdt,balance_after_usdt,equity_after_usdt,note,strategy";

    fn row(ts: &str, id: u64, event: &str, sym: &str, side: &str, stars: u8, sig: &str, net: f64) -> String {
        format!(
            "{ts},{id},{event},{sym},{side},{stars},5m+15m+1h,{sig},1.0,1.0,0.0,100.0,10.0,0.0,0.05,{net:.4},900.0,900.0,note;x,BALANCED"
        )
    }

    #[test]
    fn test_build_signal_stats_groups_and_pnl() {
        let lines = vec![
            HEADER.to_string(),
            // #1 PUMP long: open fee -0.5, SL -40 => -40.5 (loss), 10 min hold
            row("2026-12-01T00:00:00+00:00", 1, "OPEN", "AAAUSDT", "LONG", 2, "PRICE_PUMP", -0.5),
            row("2026-12-01T00:10:00+00:00", 1, "STOP_LOSS", "AAAUSDT", "LONG", 2, "PRICE_PUMP", -40.0),
            // #2 EMA long: TP1 +20 then BE +0.2 => +19.7 (win), 60 min hold
            row("2026-12-01T01:00:00+00:00", 2, "OPEN", "BBBUSDT", "LONG", 3, "EMA_BULL_CROSS", -0.5),
            row("2026-12-01T01:30:00+00:00", 2, "TP1_PARTIAL", "BBBUSDT", "LONG", 3, "EMA_BULL_CROSS", 20.0),
            row("2026-12-01T02:00:00+00:00", 2, "BREAKEVEN_SL", "BBBUSDT", "LONG", 3, "EMA_BULL_CROSS", 0.2),
            // #3 PUMP short (different side), SL => -30.5
            row("2026-12-01T03:00:00+00:00", 3, "OPEN", "AAAUSDT", "SHORT", 2, "PRICE_PUMP", -0.5),
            row("2026-12-01T03:20:00+00:00", 3, "STOP_LOSS", "AAAUSDT", "SHORT", 2, "PRICE_PUMP", -30.0),
            // #4 still open
            row("2026-12-01T04:00:00+00:00", 4, "OPEN", "CCCUSDT", "LONG", 2, "RSI_OVERSOLD", -0.5),
        ];
        let rep = build_signal_stats_from_csv(&lines.join("\n"));

        assert_eq!(rep.total.trades, 3);
        assert_eq!(rep.total.wins, 1);
        assert_eq!(rep.total.losses, 2);
        assert!((rep.total.net_pnl - (-40.5 + 19.7 - 30.5)).abs() < 1e-6);
        assert_eq!(rep.still_open, 1);
        assert_eq!(rep.reached_tp1, 1);

        // Worst group first
        assert_eq!(rep.by_signal[0].0, "PRICE_PUMP");
        assert_eq!(rep.by_signal[0].1.trades, 2);
        assert_eq!(rep.by_signal[0].1.wins, 0);
        assert!((rep.by_signal[0].1.net_pnl - (-71.0)).abs() < 1e-6);
        assert_eq!(rep.by_signal[1].0, "EMA_BULL_CROSS");
        assert!(rep.by_signal[1].1.profit_factor().is_none());

        let stop = rep.by_exit.iter().find(|(k, _)| k == "STOP_LOSS").unwrap();
        assert_eq!(stop.1.trades, 2);
        let stars3 = rep.by_stars.iter().find(|(k, _)| k == "3").unwrap();
        assert_eq!(stars3.1.wins, 1);
        assert_eq!(rep.by_side.len(), 2);

        assert!((rep.avg_hold_mins_win.unwrap() - 60.0).abs() < 1e-6);
        assert!((rep.avg_hold_mins_loss.unwrap() - 15.0).abs() < 1e-6);

        let pf_total = rep.total.profit_factor().unwrap();
        assert!((pf_total - 19.7 / 71.0).abs() < 1e-6);
    }

    #[test]
    fn test_canonical_signal_key_merges_legacy_and_rust_rows() {
        let lines = vec![
            HEADER.to_string(),
            row("2026-12-01T00:00:00+00:00", 1, "OPEN", "AAAUSDT", "SHORT", 3, "DUMP", -0.5),
            row("2026-12-01T00:15:00+00:00", 1, "TP3_FULL_CLOSE", "AAAUSDT", "SHORT", 3, "DUMP", 40.0),
            row("2026-12-01T01:00:00+00:00", 2, "OPEN", "BBBUSDT", "SHORT", 3, "PRICE_DUMP", -0.5),
            row("2026-12-01T01:20:00+00:00", 2, "STOP_LOSS", "BBBUSDT", "SHORT", 3, "PRICE_DUMP", -20.0),
        ];
        let rep = build_signal_stats_from_csv(&lines.join("\n"));
        assert_eq!(rep.by_signal.len(), 1);
        assert_eq!(rep.by_signal[0].0, "PRICE_DUMP");
        assert_eq!(rep.by_signal[0].1.trades, 2);
        assert_eq!(rep.by_signal[0].1.wins, 1);
        assert_eq!(rep.by_signal[0].1.losses, 1);
        assert!((rep.by_signal[0].1.net_pnl - 19.0).abs() < 1e-6);
    }

    #[test]
    fn test_build_signal_stats_empty_and_garbage() {
        let rep = build_signal_stats_from_csv("");
        assert_eq!(rep.total.trades, 0);
        let rep2 = build_signal_stats_from_csv(&format!("{}\nbad,line\n", HEADER));
        assert_eq!(rep2.total.trades, 0);
        assert_eq!(rep2.still_open, 0);
    }
}
