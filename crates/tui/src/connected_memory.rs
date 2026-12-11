//! Read-only server query-pool telemetry. Transport stays in the CLI crate.
use crate::overview::{panel, terminal_text};
use crate::*;
use ratatui::{
    layout::{Constraint, Layout},
    style::Style,
    text::{Line, Span},
    widgets::{Paragraph, Wrap},
    Frame,
};
use std::time::Instant;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MemorySnapshot {
    pub pool_limit_bytes: Option<u64>,
    pub pool_reserved_bytes: Option<u64>,
    pub pool_peak_bytes: Option<u64>,
    pub pool_rejections: Option<u64>,
    /// The server process's resident memory (RSS) and the memory it may use (the container's
    /// limit, or the host's RAM); `None` when the server does not report them.
    pub process_rss_bytes: Option<u64>,
    pub process_limit_bytes: Option<u64>,
}

pub(crate) struct State {
    pub(crate) snapshot: MemorySnapshot,
    pub(crate) sampled: Instant,
    pub(crate) error: Option<String>,
    help: bool,
}

#[derive(Debug, PartialEq, Eq)]
enum Action {
    None,
    Refresh,
    Quit,
}

impl State {
    pub(crate) fn new(snapshot: MemorySnapshot) -> Self {
        Self {
            snapshot,
            sampled: Instant::now(),
            error: None,
            help: false,
        }
    }
    pub(crate) fn refresh(&mut self, result: Result<MemorySnapshot, String>) {
        match result {
            Ok(snapshot) => {
                self.snapshot = snapshot;
                self.sampled = Instant::now();
                self.error = None;
            }
            Err(error) => self.error = Some(error),
        }
    }

    fn key(&mut self, key: KeyCode) -> Action {
        match key {
            KeyCode::Char('q') => Action::Quit,
            KeyCode::Esc if self.help => {
                self.help = false;
                Action::None
            }
            KeyCode::Esc => Action::Quit,
            KeyCode::Char('?') | KeyCode::F(1) => {
                self.help = !self.help;
                Action::None
            }
            KeyCode::Char('r') => Action::Refresh,
            _ => Action::None,
        }
    }
}

fn compact_byte_counter(bytes: u64) -> String {
    if bytes < 1024 {
        return format!("{bytes} B");
    }
    let (unit, divisor) = if bytes < (1 << 20) {
        ("KiB", 1 << 10)
    } else if bytes < (1 << 30) {
        ("MiB", 1 << 20)
    } else {
        ("GiB", 1 << 30)
    };
    format!("{:.2} {unit}", bytes as f64 / divisor as f64)
}

fn byte_counter(bytes: u64) -> String {
    let compact = compact_byte_counter(bytes);
    if bytes < 1024 {
        compact
    } else {
        format!("{compact} ({bytes} B)")
    }
}

fn pool_budget(snapshot: &MemorySnapshot, lang: Language) -> (Option<String>, String) {
    let (Some(limit), Some(reserved)) = (snapshot.pool_limit_bytes, snapshot.pool_reserved_bytes)
    else {
        return (
            None,
            lang.choose(
                "orçamento restante desconhecido",
                "remaining budget unknown",
            )
            .into(),
        );
    };
    if limit == 0 {
        return (
            None,
            lang.choose(
                "orçamento restante desconhecido",
                "remaining budget unknown",
            )
            .into(),
        );
    }
    let percent = reserved as f64 / limit as f64 * 100.0;
    let utilization = if percent < 10_000.0 {
        format!("{percent:.1}%")
    } else {
        format!("{percent:.1e}%")
    };
    let remaining = if let Some(bytes) = limit.checked_sub(reserved) {
        format!(
            "{} {}",
            lang.choose("orçamento restante", "remaining budget"),
            compact_byte_counter(bytes)
        )
    } else {
        format!(
            "{} {}",
            lang.choose("acima do limite em", "over limit by"),
            compact_byte_counter(reserved - limit)
        )
    };
    (Some(utilization), remaining)
}

fn render(
    frame: &mut Frame,
    state: &State,
    address: &str,
    graph: &str,
    lang: Language,
    no_color: bool,
) {
    render_at(frame, frame.area(), state, address, graph, lang, no_color);
}

pub(crate) fn render_at(
    frame: &mut Frame,
    area: ratatui::layout::Rect,
    state: &State,
    address: &str,
    graph: &str,
    lang: Language,
    no_color: bool,
) {
    let areas = Layout::vertical([
        Constraint::Length(3),
        Constraint::Length(if state.error.is_some() { 5 } else { 3 }),
        Constraint::Min(0),
        Constraint::Length(3),
    ])
    .split(area);
    frame.render_widget(
        Paragraph::new(format!(
            " BRAINWIRE / {} / {} @ {}",
            lang.choose("MEMÓRIA", "MEMORY"),
            terminal_text(graph),
            terminal_text(address)
        ))
        .block(panel("", ACCENT, no_color)),
        areas[0],
    );
    let mut status = format!(
        " {} • {} {}s • CALL db.memory()",
        lang.choose("SNAPSHOT DO SERVIDOR", "SERVER SNAPSHOT"),
        lang.choose("idade", "age"),
        state.sampled.elapsed().as_secs()
    );
    let title = if let Some(error) = &state.error {
        status.push_str(&format!(
            "\n {}",
            terminal_text(error).chars().take(240).collect::<String>()
        ));
        lang.choose(
            "DESATUALIZADO • atualização falhou",
            "STALE • refresh failed",
        )
    } else {
        ""
    };
    frame.render_widget(
        Paragraph::new(status)
            .wrap(Wrap { trim: false })
            .block(panel(
                title,
                if state.error.is_some() { AMBER } else { CYAN },
                no_color,
            )),
        areas[1],
    );
    frame.render_widget(
        Paragraph::new(if state.help {
            lang.choose(
                " ? F1 Esc fecha • r atualiza • q sai",
                " ? F1 Esc close • r refresh • q quit",
            )
        } else {
            lang.choose(
                " r atualiza • ? ajuda • q sai",
                " r refresh • ? help • q quit",
            )
        })
        .block(panel("", ACCENT, no_color)),
        areas[3],
    );
    if state.help {
        frame.render_widget(
            Paragraph::new(lang.choose(
                "Pool do servidor: todos os grafos.\nNão é RSS, RAM ou cache do RocksDB.\n\nLIMITE: teto; não é RAM alocada.\nRESERVADO: inclui esta consulta.\nPICO: maior reserva desde o início.\nREJEIÇÕES: recusas desde o início.\n\nPode durar até o fim da transação.\nr atualiza; falhas mantêm dados antigos.",
                "The server's pool spans all graphs.\nNot RSS, RAM or the RocksDB cache.\n\nLIMIT: cap, not allocated RAM.\nRESERVED: includes this sampling query.\nPEAK: highest since server start.\nREJECTIONS: refusals since start.\n\nMay last until transaction end.\nr refreshes; errors keep stale data.",
            ))
            .wrap(Wrap { trim: false })
            .block(panel(
                lang.choose("GUIA RÁPIDO / MEMÓRIA", "QUICK GUIDE / MEMORY"),
                CYAN,
                no_color,
            )),
            areas[2],
        );
        return;
    }
    let unknown = lang.choose("desconhecido", "unknown");
    let values = [
        state.snapshot.pool_limit_bytes,
        state.snapshot.pool_reserved_bytes,
        state.snapshot.pool_peak_bytes,
        state.snapshot.pool_rejections,
    ];
    let labels = [
        lang.choose("LIMITE", "LIMIT"),
        lang.choose("RESERVADO", "RESERVED"),
        lang.choose("PICO", "PEAK"),
        lang.choose("REJEIÇÕES", "REJECTIONS"),
    ];
    let (utilization, remaining) = pool_budget(&state.snapshot, lang);
    let reserved_explanation = format!(
        "{}; {}.",
        lang.choose("Inclui consulta desta amostra", "Includes sampling query"),
        remaining
    );
    let explanations = [
        lang.choose(
            "Limite configurado de reservas do pool compartilhado de consultas.",
            "Configured shared query reservation limit.",
        ),
        reserved_explanation.as_str(),
        lang.choose(
            "Maior reserva contabilizada durante a vida deste servidor.",
            "Peak accounted reservations over this server's lifetime.",
        ),
        lang.choose(
            "Reservas rejeitadas durante a vida deste servidor.",
            "Rejected reservations over this server's lifetime.",
        ),
    ];
    let accent = if no_color {
        Style::default()
    } else {
        Style::default().fg(ACCENT)
    };
    let process = match (
        state.snapshot.process_rss_bytes,
        state.snapshot.process_limit_bytes,
    ) {
        (Some(rss), Some(limit)) if limit > 0 => format!(
            "{} {} {} ({:.1}%)",
            compact_byte_counter(rss),
            lang.choose("de", "of"),
            compact_byte_counter(limit),
            rss as f64 / limit as f64 * 100.0
        ),
        (Some(rss), _) => compact_byte_counter(rss),
        (None, _) => unknown.into(),
    };
    let mut lines = vec![
        Line::from(vec![
            Span::raw(lang.choose(" RAM DO PROCESSO (RSS)  ", " PROCESS RAM (RSS)  ")),
            Span::styled(process, accent),
        ]),
        Line::raw(lang.choose(
            " RAM que o servidor usa agora, de um limite do contêiner ou da máquina.",
            " RAM the server uses now, of the container's or the host's limit.",
        )),
        Line::raw(lang.choose(
            " Pool de consultas: todos os grafos. Reservas, não RSS nem cache.",
            " Query pool: all graphs. Reservations, not RSS, RAM or cache.",
        )),
    ];
    for i in 0..4 {
        let mut value = values[i]
            .map(|v| {
                if i == 3 {
                    v.to_string()
                } else {
                    byte_counter(v)
                }
            })
            .unwrap_or_else(|| unknown.into());
        if i == 1 {
            if let Some(utilization) = &utilization {
                value.push_str(&format!(" • {utilization}"));
            }
        }
        lines.push(Line::from(vec![
            Span::raw(format!(" {}  ", labels[i])),
            Span::styled(value, accent),
        ]));
        lines.push(Line::raw(format!(" {}", explanations[i])));
    }
    frame.render_widget(
        Paragraph::new(lines)
            .wrap(Wrap { trim: false })
            .block(panel(
                lang.choose(
                    "PROCESSO E POOL DE CONSULTAS / SOMENTE LEITURA",
                    "PROCESS AND QUERY POOL / READ ONLY",
                ),
                CYAN,
                no_color,
            )),
        areas[2],
    );
}

/// Replace one complete sample on refresh; failures retain and mark the old sample.
pub fn run_connected_memory(
    options: &Options,
    address: &str,
    graph: &str,
    mut fetch: impl FnMut() -> Result<MemorySnapshot, String>,
) -> Result<(), String> {
    let lang = Language::parse(&options.lang)?;
    if options.view != "memory" {
        return Err("connected memory requires --view memory".into());
    }
    if options.snapshot
        && (!(80..=240).contains(&options.width) || !(24..=80).contains(&options.height))
    {
        return Err("snapshot size must be 80..240 columns and 24..80 rows".into());
    }
    if !options.snapshot && (!io::stdin().is_terminal() || !io::stdout().is_terminal()) {
        return Err("interactive shell requires a terminal; use --snapshot for plain text".into());
    }
    let no_color = std::env::var_os("NO_COLOR").is_some();
    let mut state = State::new(fetch()?);
    if options.snapshot {
        let mut terminal = Terminal::new(TestBackend::new(options.width, options.height))
            .map_err(|e| e.to_string())?;
        terminal
            .draw(|f| render(f, &state, address, graph, lang, no_color))
            .map_err(|e| e.to_string())?;
        let buffer = terminal.backend().buffer();
        for y in 0..options.height {
            let row: String = (0..options.width)
                .map(|x| buffer[(x, y)].symbol())
                .collect();
            println!("{}", row.trim_end());
        }
        return Ok(());
    }
    let _guard = TerminalGuard::enter()?;
    let mut terminal =
        Terminal::new(CrosstermBackend::new(io::stdout())).map_err(|e| e.to_string())?;
    loop {
        terminal
            .draw(|f| render(f, &state, address, graph, lang, no_color))
            .map_err(|e| e.to_string())?;
        if !event::poll(Duration::from_secs(1)).map_err(|e| e.to_string())? {
            continue;
        }
        if let Event::Key(key) = event::read().map_err(|e| e.to_string())? {
            if key.kind != event::KeyEventKind::Press {
                continue;
            }
            match state.key(key.code) {
                Action::Quit => return Ok(()),
                Action::Refresh => state.refresh(fetch()),
                Action::None => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn sample() -> MemorySnapshot {
        MemorySnapshot {
            pool_limit_bytes: Some(1000),
            pool_reserved_bytes: Some(10),
            pool_peak_bytes: Some(20),
            pool_rejections: Some(0),
            ..Default::default()
        }
    }
    fn text(state: &State, lang: Language, w: u16, h: u16) -> String {
        let mut terminal = Terminal::new(TestBackend::new(w, h)).unwrap();
        terminal
            .draw(|f| render(f, state, "server\x1b[31m", "graph\n", lang, true))
            .unwrap();
        assert!(terminal
            .backend()
            .buffer()
            .content
            .iter()
            .all(|c| c.fg == Color::Reset && c.bg == Color::Reset));
        terminal
            .backend()
            .buffer()
            .content
            .iter()
            .map(|c| c.symbol())
            .collect()
    }
    #[test]
    fn refresh_retains_stale_data_and_age_then_recovers() {
        let mut state = State::new(sample());
        state.sampled = Instant::now() - Duration::from_secs(42);
        let sampled = state.sampled;
        state.refresh(Err("offline\x1b[31m".into()));
        assert_eq!(state.snapshot, sample());
        assert_eq!(state.sampled, sampled);
        for lang in [Language::En, Language::PtBr] {
            let rendered = text(&state, lang, 80, 24);
            for expected in [
                lang.choose("DESATUALIZADO", "STALE"),
                "42s",
                "1000 B",
                "10 B",
                "20 B",
                "RSS",
                "cache",
                lang.choose("REJEIÇÕES", "REJECTIONS"),
            ] {
                assert!(rendered.contains(expected), "{expected}: {rendered}");
            }
            assert!(!rendered.contains('\x1b'));
        }
        state.refresh(Ok(MemorySnapshot::default()));
        assert!(state.error.is_none());
        assert!(state.sampled > sampled);
        assert_eq!(
            text(&state, Language::En, 80, 24)
                .matches("unknown")
                .count(),
            6
        );
    }

    #[test]
    fn contextual_help_keys_preserve_sample_and_quit_behavior() {
        let mut state = State::new(sample());
        let sampled = state.sampled;
        for key in [KeyCode::Char('?'), KeyCode::F(1)] {
            assert_eq!(state.key(key), Action::None);
            assert!(state.help);
            assert_eq!(state.key(KeyCode::Char('r')), Action::Refresh);
            assert!(state.help);
            assert_eq!(state.key(KeyCode::Char('q')), Action::Quit);
            assert_eq!(state.key(KeyCode::Esc), Action::None);
            assert!(!state.help);
            assert_eq!(state.snapshot, sample());
            assert_eq!(state.sampled, sampled);
            assert_eq!(state.key(key), Action::None);
            assert_eq!(state.key(key), Action::None);
            assert!(!state.help);
        }
        assert_eq!(state.key(KeyCode::Esc), Action::Quit);
        assert_eq!(state.key(KeyCode::Char('q')), Action::Quit);
        assert_eq!(state.key(KeyCode::Down), Action::None);
    }

    #[test]
    fn contextual_help_explains_scope_and_controls_in_both_languages() {
        let mut state = State::new(sample());
        state.key(KeyCode::F(1));
        for stale in [false, true] {
            if stale {
                state.refresh(Err("offline".into()));
            }
            for lang in [Language::En, Language::PtBr] {
                for width in [40, 80] {
                    let rendered = text(&state, lang, width, 24);
                    for expected in [
                        lang.choose("GUIA RÁPIDO", "QUICK GUIDE"),
                        lang.choose("todos os grafos", "all graphs"),
                        lang.choose("LIMITE:", "LIMIT:"),
                        lang.choose("RESERVADO:", "RESERVED:"),
                        lang.choose("PICO:", "PEAK:"),
                        lang.choose("REJEIÇÕES:", "REJECTIONS:"),
                        lang.choose("fim da transação", "transaction end"),
                        "RSS",
                        "RocksDB",
                        "Esc",
                        lang.choose("r atualiza", "r refresh"),
                        lang.choose("q sai", "q quit"),
                    ] {
                        assert!(
                            rendered.contains(expected),
                            "{width}: {expected}: {rendered}"
                        );
                    }
                    if stale {
                        assert!(rendered.contains(lang.choose("DESATUALIZADO", "STALE")));
                    }
                }
            }
        }
        for (w, h) in [(40, 24), (40, 12), (1, 1)] {
            let _ = text(&state, Language::En, w, h);
        }
    }
    #[test]
    fn bilingual_narrow_render_keeps_all_counters_and_scope() {
        for lang in [Language::En, Language::PtBr] {
            for (w, h) in [(80, 24), (120, 36), (160, 48), (240, 80)] {
                let rendered = text(&State::new(sample()), lang, w, h);
                for expected in [
                    "1000 B",
                    "10 B",
                    "20 B",
                    lang.choose("REJEIÇÕES", "REJECTIONS"),
                    lang.choose("todos os grafos", "all graphs"),
                    lang.choose("consulta desta amostra", "sampling query"),
                    "RSS",
                    "cache",
                ] {
                    assert!(rendered.contains(expected), "{w}x{h}: {expected}");
                }
                assert!(!rendered.contains('\x1b'));
            }
        }
        for (w, h) in [(40, 24), (1, 1)] {
            let _ = text(&State::new(sample()), Language::En, w, h);
        }
    }
    #[test]
    fn snapshot_options_are_validated_before_fetch_and_theme_uses_green_cyan() {
        let options = Options {
            demo: false,
            lang: "en".into(),
            no_anim: true,
            snapshot: true,
            view: "memory".into(),
            width: 79,
            height: 24,
        };
        assert!(run_connected_memory(&options, "server", "graph", || panic!(
            "must validate before fetch"
        ))
        .unwrap_err()
        .contains("snapshot size"));
        let state = State::new(sample());
        let mut terminal = Terminal::new(TestBackend::new(80, 24)).unwrap();
        terminal
            .draw(|f| render(f, &state, "server", "graph", Language::En, false))
            .unwrap();
        let cells = &terminal.backend().buffer().content;
        assert!(cells.iter().any(|c| c.fg == ACCENT));
        assert!(cells.iter().any(|c| c.fg == CYAN));
    }
    #[test]
    fn pool_utilization_and_remaining_budget_are_scoped_and_handle_unknowns() {
        let snapshot = MemorySnapshot {
            pool_limit_bytes: Some(1000),
            pool_reserved_bytes: Some(250),
            pool_peak_bytes: Some(400),
            pool_rejections: Some(2),
            ..Default::default()
        };
        for lang in [Language::En, Language::PtBr] {
            let mut state = State::new(snapshot.clone());
            for stale in [false, true] {
                if stale {
                    state.refresh(Err("offline".into()));
                }
                let rendered = text(&state, lang, 80, 24);
                assert!(rendered.contains("25.0%"), "{rendered}");
                assert!(rendered.contains("750 B"), "{rendered}");
                assert!(
                    rendered.contains(lang.choose("não RSS", "not RSS")),
                    "{rendered}"
                );
                assert!(
                    rendered.contains(lang.choose("consulta desta amostra", "sampling query")),
                    "{rendered}"
                );
                assert!(
                    rendered.contains("RSS") && rendered.contains("cache"),
                    "{rendered}"
                );
            }
        }
        let over = MemorySnapshot {
            pool_reserved_bytes: Some(1200),
            ..snapshot.clone()
        };
        let rendered = text(&State::new(over), Language::En, 80, 24);
        assert!(
            rendered.contains("120.0%") && rendered.contains("over limit by 200 B"),
            "{rendered}"
        );
        for limit in [None, Some(0)] {
            let unknown = MemorySnapshot {
                pool_limit_bytes: limit,
                ..snapshot.clone()
            };
            let rendered = text(&State::new(unknown), Language::En, 80, 24);
            assert!(!rendered.contains('%'), "{rendered}");
            assert!(rendered.contains("remaining budget unknown"), "{rendered}");
        }
        let extreme = MemorySnapshot {
            pool_limit_bytes: Some(1),
            pool_reserved_bytes: Some(u64::MAX),
            ..snapshot.clone()
        };
        let mut state = State::new(extreme);
        state.refresh(Err("offline".into()));
        for lang in [Language::En, Language::PtBr] {
            let rendered = text(&state, lang, 80, 24);
            assert!(rendered.contains("1.8e21%"), "{rendered}");
            assert!(
                rendered.contains("RSS") && rendered.contains("cache"),
                "{rendered}"
            );
        }
        let unknown = MemorySnapshot {
            pool_reserved_bytes: None,
            ..snapshot
        };
        let rendered = text(&State::new(unknown), Language::En, 80, 24);
        assert!(!rendered.contains('%'), "{rendered}");
        assert!(rendered.contains("remaining budget unknown"), "{rendered}");
    }

    #[test]
    fn human_byte_counters_keep_exact_values_in_compact_bilingual_render() {
        assert_eq!(byte_counter(1023), "1023 B");
        assert_eq!(byte_counter(1024), "1.00 KiB (1024 B)");
        assert_eq!(byte_counter(1 << 20), "1.00 MiB (1048576 B)");
        assert_eq!(byte_counter(1 << 30), "1.00 GiB (1073741824 B)");
        let snapshot = MemorySnapshot {
            pool_limit_bytes: Some(64 << 20),
            pool_reserved_bytes: Some(1536),
            pool_peak_bytes: Some(2 << 30),
            pool_rejections: Some(1024),
            ..Default::default()
        };
        for lang in [Language::En, Language::PtBr] {
            let mut state = State::new(snapshot.clone());
            for stale in [false, true] {
                if stale {
                    state.refresh(Err("offline".into()));
                }
                let rendered = text(&state, lang, 80, 24);
                for expected in [
                    "64.00 MiB (67108864 B)",
                    "1.50 KiB (1536 B)",
                    "2.00 GiB (2147483648 B)",
                    "RSS",
                    "cache",
                ] {
                    assert!(rendered.contains(expected), "{expected}: {rendered}");
                }
                assert!(rendered.contains(lang.choose("REJEIÇÕES  1024", "REJECTIONS  1024")));
                assert!(
                    !rendered.contains("1.00 KiB (1024 B)"),
                    "rejections must remain a count"
                );
            }
        }
    }

    #[test]
    fn process_ram_is_shown_beside_the_pool_in_both_languages() {
        let state = State::new(MemorySnapshot {
            process_rss_bytes: Some(1 << 30),
            process_limit_bytes: Some(4 << 30),
            ..sample()
        });
        let en = text(&state, Language::En, 80, 24);
        assert!(
            en.contains("PROCESS RAM (RSS)  1.00 GiB of 4.00 GiB (25.0%)"),
            "{en}"
        );
        assert!(en.contains("RAM the server uses now"), "{en}");
        assert!(en.contains("REJECTIONS"), "{en}");
        let pt = text(&state, Language::PtBr, 80, 24);
        assert!(
            pt.contains("RAM DO PROCESSO (RSS)  1.00 GiB de 4.00 GiB (25.0%)"),
            "{pt}"
        );
        let unknown = text(&State::new(sample()), Language::En, 80, 24);
        assert!(unknown.contains("PROCESS RAM (RSS)  unknown"), "{unknown}");
    }
}
