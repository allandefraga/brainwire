//! Read-only schema connections, independent of stored instance counts.

use std::collections::BTreeMap;

use crate::overview::{panel, terminal_text, text_style};
use crate::{selection_style, Language, ACCENT, CYAN, MUTED, PALE};
use ratatui::{
    layout::{Constraint, Layout, Rect},
    style::Modifier,
    text::{Line, Span},
    widgets::{Paragraph, Wrap},
    Frame,
};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OntologySummary {
    pub nodes: Vec<OntologyNode>,
    pub edges: Vec<OntologyEdge>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OntologyNode {
    pub label: String,
    pub properties: Vec<String>,
    pub property_types: BTreeMap<String, String>,
    pub indexed_fields: Vec<String>,
    /// A virtual type's source kind and attached graph (`unity · crm`); `None` when stored.
    pub virtual_source: Option<String>,
    /// Whether the reader sees no node of this type (`None`: not checked).
    pub empty: Option<bool>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OntologyEdge {
    pub name: String,
    pub source: String,
    pub target: String,
    pub properties: Vec<String>,
    pub property_types: BTreeMap<String, String>,
    /// A virtual relationship or link's source kind and attached graph; `None` when stored.
    pub virtual_source: Option<String>,
}

/// A label the application keeps for itself (`_LayoutMeta`), not a domain type.
fn internal(label: &str) -> bool {
    label.starts_with('_')
}

/// What the list and the inspector say of a type besides its name: internal, empty.
fn notes(node: &OntologyNode, lang: Language) -> Option<String> {
    let notes: Vec<&str> = [
        internal(&node.label).then(|| lang.choose("interno", "internal")),
        (node.empty == Some(true)).then(|| lang.choose("vazio", "empty")),
    ]
    .into_iter()
    .flatten()
    .collect();
    (!notes.is_empty()).then(|| notes.join(" · "))
}

/// The tags after a type in the list: virtual (◇; the inspector names the source), then notes.
fn type_tags(node: &OntologyNode, lang: Language) -> String {
    let mut tags = String::new();
    if node.virtual_source.is_some() {
        tags.push_str(" ◇");
    }
    if let Some(n) = notes(node, lang) {
        tags.push_str(&format!(" · {n}"));
    }
    tags
}

/// `virtual · <source>` for a virtual type or link.
fn origin(source: Option<&String>) -> Option<String> {
    source.map(|s| format!("virtual · {}", terminal_text(s)))
}

// Truncate by terminal cells, preserving Unicode boundaries and escaped controls.
fn fitted(text: &str, width: usize) -> String {
    let text = terminal_text(text);
    if Line::raw(text.as_str()).width() <= width {
        return text;
    }
    let mut result = String::new();
    for ch in text.chars() {
        let next_width = Line::raw(ch.to_string()).width();
        if Line::raw(result.as_str()).width() + next_width > width.saturating_sub(1) {
            break;
        }
        result.push(ch);
    }
    if width > 0 {
        result.push('…');
    }
    result
}

fn signature(edge: &OntologyEdge) -> String {
    format!(
        "{} -[:{}]-> {}",
        terminal_text(&edge.source),
        terminal_text(&edge.name),
        terminal_text(&edge.target)
    )
}

fn property_text(name: &str, types: &BTreeMap<String, String>) -> String {
    let label = terminal_text(name);
    match types.get(name) {
        Some(kind) => format!("{label}: {}", terminal_text(kind)),
        None => label,
    }
}

fn inspector(node: &OntologyNode, ontology: &OntologySummary, lang: Language) -> String {
    let mut text = format!(
        "{}{}\n\n{}\n",
        terminal_text(&node.label),
        origin(node.virtual_source.as_ref())
            .into_iter()
            .chain(notes(node, lang))
            .map(|t| format!("\n{t}"))
            .collect::<String>(),
        lang.choose("PROPRIEDADES", "PROPERTIES")
    );
    for (values, show_types) in [(&node.properties, true), (&node.indexed_fields, false)] {
        if !show_types {
            text.push_str(lang.choose("\nÍNDICES DECLARADOS\n", "\nDECLARED INDEXES\n"));
        }
        if values.is_empty() {
            text.push_str(lang.choose("  Nenhuma declaração.\n", "  No declarations.\n"));
        } else {
            for value in values {
                let label = if show_types {
                    property_text(value, &node.property_types)
                } else {
                    terminal_text(value)
                };
                text.push_str(&format!("  {label}\n"));
            }
        }
    }
    for (heading, outgoing) in [
        (lang.choose("SAÍDA", "OUTGOING"), true),
        (lang.choose("ENTRADA", "INCOMING"), false),
    ] {
        text.push_str(&format!("\n{heading}\n"));
        let mut found = false;
        for edge in &ontology.edges {
            if (outgoing && edge.source == node.label) || (!outgoing && edge.target == node.label) {
                found = true;
                text.push_str(&signature(edge));
                if let Some(o) = origin(edge.virtual_source.as_ref()) {
                    text.push_str(&format!("  ({o})"));
                }
                text.push('\n');
                if edge.source == edge.target {
                    text.push_str(lang.choose(
                        "  Conexão ao próprio tipo.\n",
                        "  Self-loop on this type.\n",
                    ));
                }
                if !edge.properties.is_empty() {
                    text.push_str(lang.choose("  Propriedades:\n", "  Properties:\n"));
                    for property in &edge.properties {
                        let label = property_text(property, &edge.property_types);
                        text.push_str(&format!("    {label}\n"));
                    }
                }
            }
        }
        if !found {
            text.push_str(lang.choose("  Nenhuma declaração.\n", "  No declarations.\n"));
        }
    }
    text.push_str(lang.choose(
        "\nConexões permitidas pelo schema; não são registros de instâncias. Índices declarados não indicam prontidão.",
        "\nConnections allowed by the schema; these are not instance records. Declared indexes do not indicate readiness.",
    ));
    text
}

fn connections(
    node: &OntologyNode,
    ontology: &OntologySummary,
    width: usize,
    lang: Language,
    no_color: bool,
) -> Vec<Line<'static>> {
    let green = text_style(ACCENT, no_color);
    let cyan = text_style(CYAN, no_color);
    let pale = text_style(PALE, no_color);
    let mut lines = vec![
        Line::styled(
            terminal_text(&node.label),
            green.add_modifier(Modifier::BOLD),
        ),
        Line::styled(
            match origin(node.virtual_source.as_ref()) {
                Some(o) => format!(
                    "{} • {o}",
                    lang.choose(
                        "Schema • conexões declaradas",
                        "Schema • declared connections"
                    )
                ),
                None => lang
                    .choose(
                        "Schema • conexões declaradas",
                        "Schema • declared connections",
                    )
                    .to_string(),
            },
            pale,
        ),
        Line::raw(""),
    ];
    let mut found = false;
    for edge in ontology
        .edges
        .iter()
        .filter(|e| e.source == node.label || e.target == node.label)
    {
        found = true;
        let name = match origin(edge.virtual_source.as_ref()) {
            Some(o) => format!("{} ({o})", terminal_text(&edge.name)),
            None => terminal_text(&edge.name),
        };
        lines.push(Line::styled(name, cyan));
        if width < 26 {
            // A text signature retains direction when boxes cannot fit.
            lines.push(Line::styled(signature(edge), green));
        } else {
            let box_width = ((width.saturating_sub(5)) / 3).clamp(4, 20);
            let gap = width.saturating_sub(box_width * 2);
            let source = fitted(&edge.source, box_width - 2);
            let target = fitted(&edge.target, box_width - 2);
            let padded = |s: &str| {
                format!(
                    "{s}{}",
                    " ".repeat((box_width - 2).saturating_sub(Line::raw(s).width()))
                )
            };
            let top = format!("┌{}┐", "─".repeat(box_width - 2));
            let bottom = format!("└{}┘", "─".repeat(box_width - 2));
            lines.push(Line::from(vec![
                Span::styled(top.clone(), green),
                Span::raw(" ".repeat(gap)),
                Span::styled(top, green),
            ]));
            let relationship = fitted(&edge.name, gap.saturating_sub(3));
            let arrow = format!(
                "─{relationship}{}>",
                "─".repeat(gap.saturating_sub(Line::raw(relationship.as_str()).width() + 2))
            );
            lines.push(Line::from(vec![
                Span::styled(format!("│{}│", padded(&source)), green),
                Span::styled(arrow, cyan),
                Span::styled(format!("│{}│", padded(&target)), green),
            ]));
            lines.push(Line::from(vec![
                Span::styled(bottom.clone(), green),
                Span::raw(" ".repeat(gap)),
                Span::styled(bottom, green),
            ]));
        }
        if edge.source == edge.target {
            lines.push(Line::styled(
                lang.choose("  ↳ próprio tipo", "  ↳ self-loop"),
                pale,
            ));
        }
        lines.push(Line::raw(""));
    }
    if !found {
        lines.push(Line::styled(
            format!("[ {} ]", terminal_text(&node.label)),
            green,
        ));
        lines.push(Line::styled(
            lang.choose(
                "Tipo isolado • sem conexões declaradas.",
                "Isolated type • no declared connections.",
            ),
            pale,
        ));
    }
    lines
}

fn connection_catalog(ontology: &OntologySummary, lang: Language) -> Vec<Line<'static>> {
    let mut lines = vec![Line::raw(format!(
        "{} {} {}",
        ontology.edges.len(),
        lang.choose(
            "assinaturas declaradas • schema, nao dados",
            "declared signatures • schema only, not stored edges",
        ),
        lang.choose("• direções preservadas", "• directions preserved")
    ))];
    if ontology.edges.is_empty() {
        lines.push(Line::raw(lang.choose(
            "Nenhuma conexão declarada no schema.",
            "No connections declared in this schema.",
        )));
    }
    for (index, edge) in ontology.edges.iter().enumerate() {
        let properties = if edge.properties.is_empty() {
            String::new()
        } else {
            format!(
                "  [{}]",
                edge.properties
                    .iter()
                    .map(|value| property_text(value, &edge.property_types))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        };
        let source =
            origin(edge.virtual_source.as_ref()).map_or(String::new(), |o| format!("  ({o})"));
        lines.push(Line::raw(format!(
            "{:>3}  {}{}{}",
            index + 1,
            signature(edge),
            properties,
            source
        )));
    }
    lines
}

fn scrolled(frame: &mut Frame, area: Rect, paragraph: Paragraph<'_>, scroll: u16) -> u16 {
    let width = area.width.saturating_sub(2);
    if width == 0 || area.height <= 2 {
        frame.render_widget(paragraph, area);
        return 0;
    }
    let max = paragraph
        .line_count(width)
        .saturating_sub(area.height.saturating_sub(2) as usize)
        .min(u16::MAX as usize) as u16;
    frame.render_widget(paragraph.scroll((scroll.min(max), 0)), area);
    max
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn render(
    frame: &mut Frame,
    area: Rect,
    ontology: &OntologySummary,
    selected: usize,
    scroll: &mut u16,
    inspect: bool,
    all_connections: bool,
    lang: Language,
    no_color: bool,
) {
    if area.width == 0 || area.height == 0 {
        *scroll = 0;
        return;
    }
    let mut max_scroll = 0;
    let wide = area.width >= 100;
    let columns = if all_connections {
        Layout::horizontal([Constraint::Length(22), Constraint::Min(1)]).split(area)
    } else if wide {
        Layout::horizontal([
            Constraint::Length(22),
            Constraint::Min(30),
            Constraint::Length(32),
        ])
        .split(area)
    } else {
        Layout::horizontal([
            Constraint::Length(area.width.min(20) / 2 + 10),
            Constraint::Min(1),
        ])
        .split(area)
    };
    let selected = selected.min(ontology.nodes.len().saturating_sub(1));
    let visible = columns[0].height.saturating_sub(2) as usize;
    let start = selected.saturating_sub(visible.saturating_sub(1));
    let mut types = ontology
        .nodes
        .iter()
        .enumerate()
        .skip(start)
        .take(visible)
        .map(|(i, node)| {
            let internal = internal(&node.label);
            Line::styled(
                format!(
                    "{} {}{}",
                    if i == selected { ">" } else { " " },
                    terminal_text(&node.label),
                    type_tags(node, lang)
                ),
                if i == selected {
                    selection_style(no_color)
                } else if internal || node.empty == Some(true) {
                    // Leftovers stand out by fading: internal or with no node.
                    text_style(MUTED, no_color).add_modifier(Modifier::DIM)
                } else {
                    text_style(PALE, no_color)
                },
            )
        })
        .collect::<Vec<_>>();
    if ontology.nodes.is_empty() {
        types.push(Line::raw(lang.choose("Nenhum tipo.", "No types.")));
    }
    frame.render_widget(
        Paragraph::new(types)
            .style(text_style(PALE, no_color))
            .block(panel(
                lang.choose("TIPOS • ↑↓", "TYPES • ↑↓"),
                ACCENT,
                no_color,
            )),
        columns[0],
    );
    let graph_area = columns[1];
    let detail_area = if wide && !all_connections {
        columns[2]
    } else {
        columns[1]
    };
    if all_connections {
        let lines = connection_catalog(ontology, lang);
        max_scroll = max_scroll.max(scrolled(
            frame,
            graph_area,
            Paragraph::new(lines)
                .style(text_style(PALE, no_color))
                .wrap(Wrap { trim: false })
                .block(panel(
                    lang.choose(
                        "TODAS AS CONEXÕES • PgUp/PgDn",
                        "ALL CONNECTIONS • PgUp/PgDn",
                    ),
                    ACCENT,
                    no_color,
                )),
            *scroll,
        ));
    } else if let Some(node) = ontology.nodes.get(selected) {
        if wide || !inspect {
            let lines = connections(
                node,
                ontology,
                graph_area.width.saturating_sub(2) as usize,
                lang,
                no_color,
            );
            let paragraph = Paragraph::new(lines)
                .style(text_style(PALE, no_color))
                .block(panel(
                    lang.choose("CONEXÕES • PgUp/PgDn", "CONNECTIONS • PgUp/PgDn"),
                    ACCENT,
                    no_color,
                ));
            let paragraph = if graph_area.width.saturating_sub(2) < 26 {
                paragraph.wrap(Wrap { trim: false })
            } else {
                paragraph
            };
            max_scroll = max_scroll.max(scrolled(frame, graph_area, paragraph, *scroll));
        }
        if wide || inspect {
            max_scroll = max_scroll.max(scrolled(
                frame,
                detail_area,
                Paragraph::new(inspector(node, ontology, lang))
                    .style(text_style(PALE, no_color))
                    .wrap(Wrap { trim: false })
                    .block(panel(
                        lang.choose("INSPETOR • Enter/F1", "INSPECTOR • Enter/F1"),
                        CYAN,
                        no_color,
                    )),
                *scroll,
            ));
        }
    } else {
        frame.render_widget(
            Paragraph::new(lang.choose("Nenhuma ontologia declarada neste grafo.\n\nTipos e conexões aparecem após declarar o schema.", "No ontology declared for this graph.\n\nTypes and connections appear after declaring a schema.")).style(text_style(PALE, no_color)).wrap(Wrap { trim: false }).block(panel(lang.choose("ONTOLOGIA", "ONTOLOGY"), ACCENT, no_color)),
            graph_area,
        );
    }
    *scroll = (*scroll).min(max_scroll);
}

#[cfg(test)]
mod tests {
    use super::*;
    use ratatui::{backend::TestBackend, style::Color, Terminal};

    fn schema() -> OntologySummary {
        OntologySummary {
            nodes: vec![
                OntologyNode {
                    label: "Customer".into(),
                    properties: vec!["email: String".into()],
                    indexed_fields: vec!["email".into()],
                    ..Default::default()
                },
                OntologyNode {
                    label: "Company".into(),
                    ..Default::default()
                },
                OntologyNode {
                    label: "Isolated".into(),
                    ..Default::default()
                },
            ],
            edges: vec![
                OntologyEdge {
                    name: "WORKS_AT".into(),
                    source: "Customer".into(),
                    target: "Company".into(),
                    properties: vec!["since: DateTime".into()],
                    ..Default::default()
                },
                OntologyEdge {
                    name: "KNOWS".into(),
                    source: "Customer".into(),
                    target: "Customer".into(),
                    ..Default::default()
                },
                OntologyEdge {
                    name: "EMPLOYS".into(),
                    source: "Company".into(),
                    target: "Customer".into(),
                    ..Default::default()
                },
            ],
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn draw(
        schema: &OntologySummary,
        width: u16,
        height: u16,
        selected: usize,
        scroll: u16,
        inspect: bool,
        all_connections: bool,
        lang: Language,
    ) -> (String, Terminal<TestBackend>) {
        let mut terminal = Terminal::new(TestBackend::new(width, height)).unwrap();
        let mut scroll = scroll;
        terminal
            .draw(|frame| {
                render(
                    frame,
                    frame.area(),
                    schema,
                    selected,
                    &mut scroll,
                    inspect,
                    all_connections,
                    lang,
                    true,
                )
            })
            .unwrap();
        let text = (0..height)
            .map(|y| {
                (0..width)
                    .map(|x| terminal.backend().buffer()[(x, y)].symbol())
                    .collect::<String>()
            })
            .collect::<Vec<_>>()
            .join("\n");
        (text, terminal)
    }

    #[test]
    fn wide_schema_has_directed_boxes_and_inspector() {
        let (text, terminal) = draw(&schema(), 160, 48, 0, 0, false, false, Language::En);
        for expected in [
            "Customer",
            "Company",
            "WORKS_AT",
            "EMPLOYS",
            "self-loop",
            "PROPERTIES",
            "DECLARED INDEXES",
            "OUTGOING",
            "INCOMING",
            "email: String",
            "since: DateTime",
            "┌",
            "─>",
        ] {
            assert!(text.contains(expected), "missing {expected}");
        }
        assert!(terminal
            .backend()
            .buffer()
            .content
            .iter()
            .all(|cell| cell.fg == Color::Reset && cell.bg == Color::Reset));
    }

    #[test]
    fn compact_toggle_and_localization_preserve_canonical_names() {
        let (graph, _) = draw(&schema(), 80, 24, 0, 0, false, false, Language::PtBr);
        assert!(graph.contains("CONEXÕES"));
        assert!(graph.contains("WORKS_AT"));
        assert!(!graph.contains("PROPRIEDADES"));
        let (inspector, _) = draw(&schema(), 80, 24, 0, 0, true, false, Language::PtBr);
        assert!(inspector.contains("PROPRIEDADES"));
        assert!(inspector.contains("ÍNDICES DECLARADOS"));
        assert!(inspector.contains("Customer -[:WORKS_AT]-> Company"));
    }

    #[test]
    fn schema_signatures_remain_distinct_and_scrollable() {
        let mut ontology = schema();
        ontology.edges.extend((0..12).map(|i| OntologyEdge {
            name: format!("DECLARED_{i}"),
            source: "Customer".into(),
            target: "Company".into(),
            ..Default::default()
        }));
        ontology.edges.push(OntologyEdge {
            name: "WORKS_AT".into(),
            source: "Customer".into(),
            target: "UndeclaredEndpoint".into(),
            ..Default::default()
        });
        let detail = inspector(&ontology.nodes[0], &ontology, Language::En);
        assert!(detail.contains("Customer -[:WORKS_AT]-> Company"));
        assert!(detail.contains("Customer -[:WORKS_AT]-> UndeclaredEndpoint"));
        let (scrolled, _) = draw(&ontology, 80, 24, 0, u16::MAX, false, false, Language::En);
        assert!(scrolled.contains("DECLARED_11"));
        let mut terminal = Terminal::new(TestBackend::new(80, 24)).unwrap();
        let mut scroll = u16::MAX;
        terminal
            .draw(|frame| {
                render(
                    frame,
                    frame.area(),
                    &ontology,
                    0,
                    &mut scroll,
                    false,
                    false,
                    Language::En,
                    true,
                )
            })
            .unwrap();
        assert!(scroll > 0 && scroll < u16::MAX);
        let last_page = terminal.backend().buffer().clone();
        scroll -= 1;
        terminal
            .draw(|frame| {
                render(
                    frame,
                    frame.area(),
                    &ontology,
                    0,
                    &mut scroll,
                    false,
                    false,
                    Language::En,
                    true,
                )
            })
            .unwrap();
        assert_ne!(&last_page, terminal.backend().buffer());
        let (company, _) = draw(&ontology, 80, 24, 1, 0, false, false, Language::En);
        assert!(!company.contains("self-loop"));
        ontology.edges[0].name = "UNTRUSTED\x1b[31m\nNAME".into();
        let (escaped, _) = draw(&ontology, 160, 48, 0, 0, false, false, Language::En);
        assert!(escaped.contains("UNTRUSTED\\u{1b}"));
        assert!(!escaped.contains('\x1b'));
    }

    fn complete_schema() -> OntologySummary {
        let nodes = (0..20)
            .map(|index| OntologyNode {
                label: format!("Entity{index:02}"),
                properties: vec!["entity_id: String".into(), "name: String".into()],
                indexed_fields: vec!["entity_id".into()],
                ..Default::default()
            })
            .collect();
        let edges = (0..20)
            .flat_map(|source| {
                (0..20).map(move |target| OntologyEdge {
                    name: "RELATES_TO".into(),
                    source: format!("Entity{source:02}"),
                    target: format!("Entity{target:02}"),
                    properties: if (source + target) % 7 == 0 {
                        vec!["weight: Float".into()]
                    } else {
                        Vec::new()
                    },
                    ..Default::default()
                })
            })
            .collect();
        OntologySummary { nodes, edges }
    }

    #[test]
    fn complete_connection_catalog_exposes_every_signature_and_scrolls_at_all_sizes() {
        let ontology = complete_schema();
        assert_eq!(ontology.nodes.len(), 20);
        assert_eq!(ontology.edges.len(), 400);
        let expected = (1..=400).collect::<std::collections::BTreeSet<_>>();
        let mut reached = std::collections::BTreeSet::new();

        for scroll in (0..400).step_by(10) {
            let (page, _) = draw(&ontology, 160, 48, 0, scroll, false, true, Language::En);
            for line in page.lines() {
                let content = line.split('│').nth(3).unwrap_or(line);
                let words = content.split_whitespace().collect::<Vec<_>>();
                for pair in words.windows(2) {
                    if pair[1].starts_with("Entity") {
                        if let Ok(number) = pair[0].parse::<usize>() {
                            if (1..=400).contains(&number) {
                                let source = (number - 1) / 20;
                                let target = (number - 1) % 20;
                                let signature =
                                    format!("Entity{source:02} -[:RELATES_TO]-> Entity{target:02}");
                                assert!(content.contains(&signature), "{content}");
                                reached.insert(number);
                            }
                        }
                    }
                }
            }
        }
        assert_eq!(reached, expected);

        for (width, height) in [(80, 24), (120, 30), (160, 48)] {
            let (first, _) = draw(&ontology, width, height, 0, 0, false, true, Language::En);
            assert!(
                first.contains("400 declared signatures"),
                "{width}x{height}: {first}"
            );
            assert!(
                first.contains("Entity00 -[:RELATES_TO]-> Entity00"),
                "{width}x{height}: {first}"
            );
            let (last, _) = draw(
                &ontology,
                width,
                height,
                0,
                u16::MAX,
                false,
                true,
                Language::En,
            );
            assert!(
                last.contains("Entity19 -[:RELATES_TO]-> Entity19"),
                "{width}x{height}: {last}"
            );
        }
    }

    #[test]
    fn empty_isolated_tiny_and_untrusted_names_are_safe() {
        let (empty, _) = draw(
            &OntologySummary::default(),
            80,
            24,
            usize::MAX,
            u16::MAX,
            false,
            false,
            Language::En,
        );
        assert!(empty.contains("No ontology declared"));
        let (isolated, _) = draw(&schema(), 80, 24, 2, 0, false, false, Language::En);
        assert!(isolated.contains("Isolated type"));
        let mut schema = schema();
        schema.nodes[0].label = "Untrusted\x1b[31m\n公司".repeat(20);
        // Keep the long label connected so box truncation is exercised too.
        for edge in &mut schema.edges {
            if edge.source == "Customer" {
                edge.source.clone_from(&schema.nodes[0].label);
            }
            if edge.target == "Customer" {
                edge.target.clone_from(&schema.nodes[0].label);
            }
        }
        schema.nodes[0].properties.push("property\x07\tend".into());
        for (width, height) in [(0, 0), (1, 1), (10, 3), (80, 24), (100, 24), (120, 36)] {
            for inspect in [false, true] {
                draw(
                    &schema,
                    width,
                    height,
                    usize::MAX,
                    u16::MAX,
                    inspect,
                    false,
                    Language::En,
                );
            }
        }
        let (text, _) = draw(&schema, 160, 48, 0, 0, true, false, Language::En);
        assert!(!text.contains('\x1b'));
        assert!(!text.contains('\x07'));
        assert!(text.contains("\\u{1b}"));
    }

    #[test]
    fn virtual_types_and_links_show_their_source() {
        let mut ontology = schema();
        ontology.nodes.push(OntologyNode {
            label: "Order".into(),
            properties: vec!["entity_id".into(), "total".into()],
            virtual_source: Some("unity · sales".into()),
            ..Default::default()
        });
        ontology.edges.push(OntologyEdge {
            name: "PLACED".into(),
            source: "Customer".into(),
            target: "Order".into(),
            virtual_source: Some("unity · sales".into()),
            ..Default::default()
        });
        let order = ontology.nodes.last().unwrap();
        let detail = inspector(order, &ontology, Language::En);
        assert!(
            detail.starts_with("Order\nvirtual · unity · sales\n"),
            "{detail}"
        );
        assert!(detail.contains("Customer -[:PLACED]-> Order  (virtual · unity · sales)"));
        // A stored type keeps its plain header; its link to a virtual type is marked.
        let customer = inspector(&ontology.nodes[0], &ontology, Language::En);
        assert!(customer.starts_with("Customer\n\n"), "{customer}");
        assert!(customer.contains("-[:PLACED]-> Order  (virtual · unity · sales)"));
        let catalog: Vec<String> = connection_catalog(&ontology, Language::En)
            .iter()
            .map(|l| l.to_string())
            .collect();
        assert!(catalog
            .iter()
            .any(|l| l.ends_with("Customer -[:PLACED]-> Order  (virtual · unity · sales)")));
        assert!(!catalog
            .iter()
            .any(|l| l.contains("WORKS_AT") && l.contains("virtual")));
    }

    #[test]
    fn internal_and_empty_types_are_tagged() {
        let mut ontology = schema();
        ontology.nodes.push(OntologyNode {
            label: "_LayoutMeta".into(),
            empty: Some(true),
            ..Default::default()
        });
        ontology.nodes[1].empty = Some(false);
        let meta = ontology.nodes.last().unwrap();
        assert_eq!(type_tags(meta, Language::PtBr), " · interno · vazio");
        assert_eq!(type_tags(meta, Language::En), " · internal · empty");
        assert_eq!(type_tags(&ontology.nodes[1], Language::En), "");
        assert!(inspector(meta, &ontology, Language::PtBr)
            .starts_with("_LayoutMeta\ninterno · vazio\n"));
        // Unchecked (an older server): no tag.
        assert_eq!(type_tags(&ontology.nodes[0], Language::En), "");
    }
}
