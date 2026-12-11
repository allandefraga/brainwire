//! Read-only disk and RocksDB state of one graph (`CALL db.storage()`). Transport stays in the
//! CLI crate.
use crate::overview::{panel, terminal_text};
use crate::*;
use ratatui::{
    layout::{Constraint, Layout},
    widgets::{Paragraph, Wrap},
    Frame,
};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

/// One column family: memtables, live data and SST files per level.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DiskFamily {
    pub name: String,
    pub memtable_bytes: Option<u64>,
    pub immutable_memtables: Option<u64>,
    pub pending_compaction_bytes: Option<u64>,
    pub live_data_bytes: Option<u64>,
    /// `(level, files, bytes)`.
    pub levels: Vec<(u32, u64, u64)>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DiskSnapshot {
    pub directory_bytes: u64,
    pub sst_files: u64,
    pub sst_bytes: u64,
    pub wal_bytes: u64,
    pub newest_sst_unix_ms: Option<u64>,
    pub virtual_graph_bytes: Option<u64>,
    pub volume_free_bytes: Option<u64>,
    pub volume_total_bytes: Option<u64>,
    pub families: Vec<DiskFamily>,
}

pub(crate) struct State {
    pub(crate) snapshot: DiskSnapshot,
    pub(crate) sampled: Instant,
    pub(crate) error: Option<String>,
    pub(crate) scroll: u16,
}

impl State {
    pub(crate) fn new(snapshot: DiskSnapshot) -> Self {
        Self {
            snapshot,
            sampled: Instant::now(),
            error: None,
            scroll: 0,
        }
    }
    pub(crate) fn refresh(&mut self, result: Result<DiskSnapshot, String>) {
        match result {
            Ok(snapshot) => {
                self.snapshot = snapshot;
                self.sampled = Instant::now();
                self.error = None;
            }
            Err(error) => self.error = Some(error),
        }
    }
    pub(crate) fn key(&mut self, key: KeyCode) {
        match key {
            KeyCode::Up => self.scroll = self.scroll.saturating_sub(1),
            KeyCode::Down => self.scroll = self.scroll.saturating_add(1),
            KeyCode::PageUp => self.scroll = self.scroll.saturating_sub(10),
            KeyCode::PageDown => self.scroll = self.scroll.saturating_add(10),
            KeyCode::Home => self.scroll = 0,
            _ => {}
        }
    }
}

pub(crate) fn bytes(n: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut v = n as f64;
    let mut unit = 0;
    while v >= 1024.0 && unit + 1 < UNITS.len() {
        v /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{n} B")
    } else {
        format!("{v:.1} {}", UNITS[unit])
    }
}

fn opt_bytes(n: Option<u64>, lang: Language) -> String {
    n.map_or_else(|| lang.choose("desconhecido", "unknown").into(), bytes)
}

fn ago(ms: u64, lang: Language) -> String {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64);
    let s = now.saturating_sub(ms) / 1000;
    let (n, unit) = match s {
        0..=119 => (s, "s"),
        120..=7199 => (s / 60, "min"),
        7200..=172_799 => (s / 3600, "h"),
        _ => (s / 86_400, "d"),
    };
    format!("{n} {unit} {}", lang.choose("atrás", "ago"))
}

/// What a column family holds, in plain words.
fn family_purpose(name: &str, lang: Language) -> &'static str {
    match name {
        "node" => lang.choose("registros dos nós", "node records"),
        "pk" => lang.choose("busca por entity_id", "entity_id lookup"),
        "out" => lang.choose("relações de saída", "outgoing relationships"),
        "in" => lang.choose("relações de entrada", "incoming relationships"),
        "idx" => lang.choose("índices de propriedade", "property indexes"),
        "acl" => lang.choose("listas de acesso", "access lists"),
        "lbl" => lang.choose("rótulos", "labels"),
        "ident" => lang.choose("identificadores", "identifiers"),
        "event" => lang.choose("eventos", "events"),
        "note" => lang.choose("notas", "notes"),
        "meta" => lang.choose("catálogo e contadores", "catalog and counters"),
        "default" => lang.choose("padrão do RocksDB", "RocksDB default"),
        _ => lang.choose("índice de relações", "relationship index"),
    }
}

fn lines(snapshot: &DiskSnapshot, lang: Language) -> Vec<String> {
    let s = snapshot;
    let mut out = vec![
        lang.choose(" DISCO DESTE GRAFO", " THIS GRAPH ON DISK").to_string(),
        format!(
            " {}  {}",
            lang.choose("TOTAL", "TOTAL"),
            bytes(s.directory_bytes)
        ),
        lang.choose(
            "   Todos os arquivos na pasta do grafo.",
            "   Every file in the graph's directory.",
        )
        .into(),
        format!(
            " SST  {} {} • {}",
            s.sst_files,
            lang.choose("arquivos", "files"),
            bytes(s.sst_bytes)
        ),
        lang.choose(
            "   Arquivos de dados ordenados que o RocksDB lê.",
            "   Sorted data files RocksDB reads.",
        )
        .into(),
        format!(" WAL  {}", bytes(s.wal_bytes)),
        lang.choose(
            "   Log de escrita (*.log): gravações ainda não levadas a SST.",
            "   Write-ahead log (*.log): writes not flushed to SST yet.",
        )
        .into(),
        format!(
            " {}  {}",
            lang.choose("ÚLTIMO FLUSH/COMPACTAÇÃO", "LAST FLUSH/COMPACTION"),
            s.newest_sst_unix_ms.map_or_else(
                || lang.choose("nenhum", "none").to_string(),
                |ms| ago(ms, lang)
            )
        ),
        lang.choose(
            "   Quando o SST mais novo foi escrito.",
            "   When the newest SST file was written.",
        )
        .into(),
        format!(
            " {}  {}",
            lang.choose("GRAFOS VIRTUAIS", "VIRTUAL GRAPHS"),
            opt_bytes(s.virtual_graph_bytes, lang)
        ),
        lang.choose(
            "   Definições, caches e spill dos grafos virtuais do servidor.",
            "   The server's virtual graph definitions, caches and spill.",
        )
        .into(),
        format!(
            " {}  {} {} {}",
            lang.choose("LIVRE NO VOLUME", "VOLUME FREE"),
            opt_bytes(s.volume_free_bytes, lang),
            lang.choose("de", "of"),
            opt_bytes(s.volume_total_bytes, lang)
        ),
        lang.choose(
            "   Espaço livre no disco onde o grafo está.",
            "   Free space on the disk holding the graph.",
        )
        .into(),
        String::new(),
        lang.choose(
            " ROCKSDB POR FAMÍLIA DE COLUNAS",
            " ROCKSDB PER COLUMN FAMILY",
        )
        .into(),
        lang.choose(
            "   memtable: gravações em memória, ainda fora do disco • imut.: memtables cheias aguardando flush • pendente: bytes que a compactação ainda vai reescrever • Ln: arquivos/bytes SST por nível",
            "   memtable: writes in memory, not on disk yet • imm.: full memtables waiting to flush • pending: bytes compaction still has to rewrite • Ln: SST files/bytes per level",
        )
        .into(),
    ];
    for f in &s.families {
        let levels: Vec<String> = f
            .levels
            .iter()
            .filter(|(_, files, _)| *files > 0)
            .map(|(l, files, b)| format!("L{l} {files}/{}", bytes(*b)))
            .collect();
        out.push(format!(
            " {:<8} {}",
            terminal_text(&f.name),
            family_purpose(&f.name, lang)
        ));
        out.push(format!(
            "   memtable {} • {} {} • {} {} • {}",
            opt_bytes(f.memtable_bytes, lang),
            lang.choose("imut.", "imm."),
            f.immutable_memtables
                .map_or_else(|| "?".into(), |n| n.to_string()),
            lang.choose("pendente", "pending"),
            opt_bytes(f.pending_compaction_bytes, lang),
            if levels.is_empty() {
                lang.choose("sem SST", "no SST").to_string()
            } else {
                levels.join(" ")
            }
        ));
    }
    out
}

pub(crate) fn render_at(
    frame: &mut Frame,
    area: ratatui::layout::Rect,
    state: &mut State,
    address: &str,
    graph: &str,
    lang: Language,
    no_color: bool,
) {
    let areas = Layout::vertical([
        Constraint::Length(3),
        Constraint::Length(if state.error.is_some() { 5 } else { 3 }),
        Constraint::Min(0),
    ])
    .split(area);
    frame.render_widget(
        Paragraph::new(format!(
            " BRAINWIRE / {} / {} @ {}",
            lang.choose("DISCO", "DISK"),
            terminal_text(graph),
            terminal_text(address)
        ))
        .block(panel("", ACCENT, no_color)),
        areas[0],
    );
    let mut status = format!(
        " {} • {} {}s • CALL db.storage()",
        lang.choose("SNAPSHOT DO SERVIDOR", "SERVER SNAPSHOT"),
        lang.choose("idade", "age"),
        state.sampled.elapsed().as_secs()
    );
    if let Some(error) = &state.error {
        status.push_str(&format!(
            "\n {}",
            terminal_text(error).chars().take(240).collect::<String>()
        ));
    }
    frame.render_widget(
        Paragraph::new(status)
            .wrap(Wrap { trim: false })
            .block(panel(
                if state.error.is_some() {
                    lang.choose(
                        "DESATUALIZADO • atualização falhou",
                        "STALE • refresh failed",
                    )
                } else {
                    ""
                },
                if state.error.is_some() { AMBER } else { CYAN },
                no_color,
            )),
        areas[1],
    );
    let text = lines(&state.snapshot, lang).join("\n");
    let paragraph = Paragraph::new(text).wrap(Wrap { trim: false });
    let inner_width = areas[2].width.saturating_sub(2);
    let inner_height = areas[2].height.saturating_sub(2) as usize;
    let max = if inner_width == 0 {
        0
    } else {
        paragraph
            .line_count(inner_width)
            .saturating_sub(inner_height)
            .min(u16::MAX as usize) as u16
    };
    state.scroll = state.scroll.min(max);
    frame.render_widget(
        paragraph.scroll((state.scroll, 0)).block(panel(
            lang.choose(
                "DISCO / SOMENTE LEITURA • ↑↓ PgUp/PgDn",
                "DISK / READ ONLY • ↑↓ PgUp/PgDn",
            ),
            CYAN,
            no_color,
        )),
        areas[2],
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    pub(crate) fn sample() -> DiskSnapshot {
        DiskSnapshot {
            directory_bytes: 3 << 30,
            sst_files: 12,
            sst_bytes: 2 << 30,
            wal_bytes: 64 << 20,
            newest_sst_unix_ms: None,
            virtual_graph_bytes: Some(300 << 20),
            volume_free_bytes: Some(24 << 30),
            volume_total_bytes: None,
            families: vec![
                DiskFamily {
                    name: "node".into(),
                    memtable_bytes: Some(8 << 20),
                    immutable_memtables: Some(1),
                    pending_compaction_bytes: Some(0),
                    live_data_bytes: Some(1 << 30),
                    levels: vec![(0, 2, 128 << 20), (1, 0, 0), (6, 10, 1 << 30)],
                },
                DiskFamily {
                    name: "acl".into(),
                    levels: vec![(0, 0, 0)],
                    ..Default::default()
                },
            ],
        }
    }

    fn text(state: &mut State, lang: Language, w: u16, h: u16) -> String {
        let mut terminal = Terminal::new(TestBackend::new(w, h)).unwrap();
        terminal
            .draw(|f| render_at(f, f.area(), state, "server", "g", lang, true))
            .unwrap();
        let buffer = terminal.backend().buffer();
        (0..h)
            .map(|y| {
                (0..w)
                    .map(|x| buffer[(x, y)].symbol())
                    .collect::<String>()
                    .trim_end()
                    .to_string()
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    #[test]
    fn disk_snapshot_names_each_number_in_both_languages() {
        let mut state = State::new(sample());
        let en = text(&mut state, Language::En, 120, 60);
        for expected in [
            "TOTAL  3.0 GiB",
            "SST  12 files • 2.0 GiB",
            "WAL  64.0 MiB",
            "LAST FLUSH/COMPACTION  none",
            "VIRTUAL GRAPHS  300.0 MiB",
            "VOLUME FREE  24.0 GiB of unknown",
            "node     node records",
            "memtable 8.0 MiB • imm. 1 • pending 0 B • L0 2/128.0 MiB L6 10/1.0 GiB",
            "acl      access lists",
            "memtable unknown • imm. ? • pending unknown • no SST",
            "Write-ahead log (*.log)",
        ] {
            assert!(en.contains(expected), "{expected}:\n{en}");
        }
        let pt = text(&mut state, Language::PtBr, 120, 60);
        for expected in [
            "DISCO DESTE GRAFO",
            "LIVRE NO VOLUME  24.0 GiB de desconhecido",
            "node     registros dos nós",
            "ROCKSDB POR FAMÍLIA DE COLUNAS",
        ] {
            assert!(pt.contains(expected), "{expected}:\n{pt}");
        }
    }

    #[test]
    fn a_small_screen_scrolls_to_the_families_and_a_failure_keeps_the_sample() {
        let mut state = State::new(sample());
        assert!(!text(&mut state, Language::En, 80, 24).contains("access lists"));
        for _ in 0..5 {
            state.key(KeyCode::PageDown);
        }
        let scrolled = text(&mut state, Language::En, 80, 24);
        assert!(scrolled.contains("access lists"), "{scrolled}");
        // Clamped to the end: one Up moves at once.
        let end = state.scroll;
        state.key(KeyCode::Up);
        assert_eq!(state.scroll, end - 1);
        state.refresh(Err("offline".into()));
        assert_eq!(state.snapshot, sample());
        assert!(text(&mut state, Language::En, 80, 24).contains("STALE"));
        let _ = text(&mut state, Language::En, 1, 1);
    }
}
