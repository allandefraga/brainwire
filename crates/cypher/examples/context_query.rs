//! How much of the evidence for a question does `db.context.query` bring, against full-text
//! search alone and full-text search plus direct neighbours, all with the same number of records?
//!
//! cargo run --release --locked --offline -p brainwire-cypher --example context_query
//!
//! Builds an invented company of 50,000 records in a temporary directory: people, teams,
//! projects, suppliers, orders, tickets, decisions and documents, many of which share the words
//! of the questions and have nothing to do with them. The evidence of each question is known by
//! construction; `-- misses` prints what the procedure does not find.
//! Half of the questions (`dev`) served to choose the defaults of the procedure
//! and the best form of each other method; what counts is the other half (`test`).
use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Instant;

use brainwire_core::{ids::NodeId, schema::GraphMapping, value::Value};
use brainwire_cypher::{execute, Out};
use brainwire_store::db::{Database, Resources, StoreConfig};
use brainwire_store::graph::{merge_edge, merge_node};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
    fn pick<'a>(&mut self, items: &'a [&'a str]) -> &'a str {
        items[self.below(items.len())]
    }
    /// Low numbers far more often: number 0 gets about a tenth of a thousand.
    fn skewed(&mut self, n: usize) -> usize {
        let unit = (self.next() >> 11) as f64 / (1u64 << 53) as f64;
        ((n as f64 + 1.0).powf(unit) - 1.0) as usize % n
    }
}

const FIRST: [&str; 60] = [
    "Ada", "Bruno", "Carla", "Dario", "Elena", "Felix", "Greta", "Hugo", "Irene", "Jonas", "Karin",
    "Lucas", "Marta", "Nils", "Olga", "Paulo", "Quinn", "Rosa", "Simon", "Tania", "Ulric", "Vera",
    "Walter", "Xenia", "Yara", "Zeno", "Alma", "Boris", "Celia", "Denis", "Edith", "Fabio",
    "Gilda", "Heitor", "Ilse", "Jorge", "Klara", "Lars", "Mina", "Noel", "Otto", "Petra", "Raul",
    "Sonia", "Tomas", "Ursula", "Victor", "Wanda", "Yves", "Zora", "Anton", "Bella", "Cesar",
    "Dora", "Emil", "Flora", "Gustav", "Helga", "Ivan", "Julia",
];
const LAST_A: [&str; 10] = [
    "Alder", "Birk", "Corvo", "Dahl", "Eker", "Falk", "Grim", "Holt", "Iver", "Juel",
];
const LAST_B: [&str; 10] = [
    "berg", "mann", "stad", "dorf", "quist", "ley", "wick", "ford", "sson", "ini",
];
const COLOURS: [&str; 20] = [
    "Amber", "Azure", "Coral", "Crimson", "Ebony", "Emerald", "Golden", "Indigo", "Ivory", "Jade",
    "Lilac", "Magenta", "Ochre", "Olive", "Pearl", "Ruby", "Sable", "Scarlet", "Teal", "Violet",
];
const BEASTS: [&str; 40] = [
    "Falcon", "Otter", "Badger", "Heron", "Lynx", "Marten", "Osprey", "Puffin", "Raven", "Stoat",
    "Tapir", "Walrus", "Bison", "Condor", "Dingo", "Egret", "Ferret", "Gecko", "Hare", "Ibis",
    "Jackal", "Koala", "Lemur", "Moose", "Newt", "Ocelot", "Panda", "Quail", "Robin", "Salmon",
    "Toucan", "Urchin", "Viper", "Wombat", "Yak", "Zebra", "Beaver", "Cobra", "Dormouse", "Eagle",
];
const FIRMS_A: [&str; 50] = [
    "Norvik", "Altena", "Brisko", "Calder", "Dravia", "Elmont", "Forsa", "Gantor", "Halden",
    "Istria", "Jorvik", "Kestrel", "Lumeno", "Mirano", "Nautis", "Orbana", "Pellam", "Quorra",
    "Rivano", "Solvik", "Tarent", "Ulmera", "Valtor", "Wexlin", "Xandor", "Yarrow", "Zephra",
    "Arbon", "Belcor", "Cintra", "Delvar", "Estrel", "Fenwick", "Galdor", "Hexton", "Imbria",
    "Jantar", "Kolmar", "Lindor", "Mercer", "Nordal", "Ostara", "Pravda", "Rondel", "Sartor",
    "Tolvan", "Umbral", "Vesper", "Wolden", "Zarina",
];
const FIRMS_B: [&str; 20] = [
    "Metals",
    "Plastics",
    "Logistics",
    "Castings",
    "Tools",
    "Fasteners",
    "Ceramics",
    "Textiles",
    "Chemicals",
    "Optics",
    "Rubber",
    "Glass",
    "Bearings",
    "Coatings",
    "Cables",
    "Motors",
    "Filters",
    "Alloys",
    "Sensors",
    "Packaging",
];
const DEFECTS: [&str; 12] = [
    "cracked",
    "leaking",
    "bent",
    "rusted",
    "missing",
    "late",
    "mislabelled",
    "scratched",
    "undersized",
    "noisy",
    "overheating",
    "loose",
];
const ITEMS: [&str; 30] = [
    "valves",
    "brackets",
    "gaskets",
    "pumps",
    "hoses",
    "rollers",
    "pulleys",
    "flanges",
    "sprockets",
    "couplings",
    "bushings",
    "impellers",
    "manifolds",
    "nozzles",
    "pistons",
    "ratchets",
    "seals",
    "shafts",
    "springs",
    "switches",
    "terminals",
    "turbines",
    "washers",
    "winches",
    "hinges",
    "clamps",
    "conveyors",
    "dampers",
    "fuses",
    "gauges",
];
const SITES: [&str; 25] = [
    "Harbour",
    "Northgate",
    "Riverside",
    "Hilltop",
    "Eastfield",
    "Lakeside",
    "Westbrook",
    "Quarry",
    "Millbank",
    "Stonebridge",
    "Oakwood",
    "Fairview",
    "Southport",
    "Ashford",
    "Kingsley",
    "Redhill",
    "Seaview",
    "Thornton",
    "Greenlaw",
    "Marshall",
    "Dunmore",
    "Whitby",
    "Larkhall",
    "Bramley",
    "Croft",
];
/// Sentences that share the words of the questions.
const NOISE: [&str; 14] = [
    "Please check with the supplier before the next delivery.",
    "The order was approved and the project can go on.",
    "Which team is waiting for the decision?",
    "The project lead asked who decided this.",
    "Approved by the team, funded this quarter.",
    "The supplier behind this order was selected last year.",
    "Purchase order reported at the site.",
    "Ask who leads the project first.",
    "Decision held up until the review.",
    "The team owns the follow up.",
    "Nobody knows who approved it.",
    "Same problem as last month.",
    "Photos are attached.",
    "Closed after a visit.",
];
const RULINGS: [&str; 6] = [
    "Approved after the price review.",
    "Approved for two years, terms renewed.",
    "Go ahead, budget confirmed.",
    "Accepted with the usual conditions.",
    "Signed off in the monthly meeting.",
    "Chosen over two alternatives.",
];
/// What somebody can know about; no other text has these words, but some job titles do.
const TOPICS: [&str; 40] = [
    "customs paperwork",
    "corrosion testing",
    "forklift batteries",
    "payroll migration",
    "warehouse lighting",
    "acoustic insulation",
    "vendor insurance",
    "thermal imaging",
    "barcode printers",
    "wastewater permits",
    "crane certification",
    "pallet recycling",
    "travel reimbursement",
    "firewall upgrades",
    "solar inverters",
    "asbestos removal",
    "hydraulic simulation",
    "trademark renewal",
    "cafeteria contracts",
    "drone inspections",
    "elevator maintenance",
    "pension forecasts",
    "glacier samples",
    "museum lending",
    "ferry timetables",
    "antenna licensing",
    "vaccine storage",
    "bakery franchising",
    "orchard irrigation",
    "satellite telemetry",
    "library digitisation",
    "tunnel ventilation",
    "parking sensors",
    "honey labelling",
    "stadium seating",
    "reef monitoring",
    "opera subtitles",
    "kindergarten safety",
    "bicycle leasing",
    "archive microfilm",
];

const LABELS: [&str; 8] = [
    "Person", "Team", "Project", "Supplier", "Order", "Ticket", "Decision", "Document",
];
const TYPES: [(&str, &str, &str); 13] = [
    ("MEMBER_OF", "Person", "Team"),
    ("OWNS", "Team", "Project"),
    ("LEADS", "Person", "Project"),
    ("PLACED_WITH", "Order", "Supplier"),
    ("FOR_PROJECT", "Order", "Project"),
    ("REQUESTED", "Person", "Order"),
    ("ABOUT", "Ticket", "Order"),
    ("OPENED", "Person", "Ticket"),
    ("SELECTS", "Decision", "Supplier"),
    ("FUNDS", "Decision", "Project"),
    ("SETTLES", "Decision", "Ticket"),
    ("MADE_BY", "Decision", "Person"),
    ("WRITTEN_BY", "Document", "Person"),
];

#[derive(Default)]
struct Company {
    /// Label, id, text.
    nodes: Vec<(&'static str, String)>,
    edges: Vec<(usize, &'static str, usize)>,
}

impl Company {
    fn node(&mut self, label: &'static str, text: String) -> usize {
        self.nodes.push((label, text));
        self.nodes.len() - 1
    }
    fn edge(&mut self, from: usize, kind: &'static str, to: usize) {
        self.edges.push((from, kind, to));
    }
    fn id(&self, node: usize) -> String {
        format!("{}-{node}", self.nodes[node].0.to_lowercase())
    }
}

struct Question {
    /// Not used to choose anything.
    test: bool,
    /// 1, 2 or 3; 0 for "who knows about".
    hops: usize,
    text: String,
    evidence: Vec<usize>,
}

fn company(rng: &mut Rng) -> (Company, Vec<Question>) {
    let mut c = Company::default();
    let names = |i: usize| {
        let last = i / FIRST.len();
        format!(
            "{} {}{}",
            FIRST[i % FIRST.len()],
            LAST_A[last / 10],
            LAST_B[last % 10]
        )
    };
    let roles = [
        "buyer",
        "engineer",
        "planner",
        "analyst",
        "technician",
        "project lead",
    ];
    let people: Vec<usize> = (0..6_000)
        .map(|i| {
            // Job titles that name a topic say nothing about who worked on it.
            let role = match i % 100 {
                0 => format!("{} clerk", TOPICS[i / 100 % TOPICS.len()]),
                _ => rng.pick(&roles).to_string(),
            };
            c.node("Person", format!("{}, {role}", names(i)))
        })
        .collect();
    let teams: Vec<usize> = (0..200)
        .map(|i| {
            c.node(
                "Team",
                format!("{} {} team", SITES[i % 25], BEASTS[i / 25 * 5]),
            )
        })
        .collect();
    let projects: Vec<usize> = (0..800)
        .map(|i| {
            c.node(
                "Project",
                format!("Project {} {}", COLOURS[i % 20], BEASTS[i / 20]),
            )
        })
        .collect();
    let suppliers: Vec<usize> = (0..1_000)
        .map(|i| {
            c.node(
                "Supplier",
                format!("{} {}", FIRMS_A[i % 50], FIRMS_B[i / 50]),
            )
        })
        .collect();
    let mut team_of = HashMap::new();
    for &p in &people {
        let team = teams[rng.below(teams.len())];
        team_of.insert(p, team);
        c.edge(p, "MEMBER_OF", team);
    }
    let (mut owned, mut leader) = (HashMap::<usize, Vec<usize>>::new(), HashMap::new());
    for (i, &p) in projects.iter().enumerate() {
        let team = teams[i % teams.len()];
        owned.entry(team).or_default().push(p);
        c.edge(team, "OWNS", p);
        let lead = people[rng.below(people.len())];
        leader.insert(p, lead);
        c.edge(lead, "LEADS", p);
    }
    let (mut selected, mut funded, mut maker) = (HashMap::new(), HashMap::new(), HashMap::new());
    let mut decide = |c: &mut Company, rng: &mut Rng, kind, about| {
        let decision = c.node("Decision", rng.pick(&RULINGS).to_string());
        let person = people[rng.below(people.len())];
        c.edge(decision, kind, about);
        c.edge(decision, "MADE_BY", person);
        maker.insert(decision, person);
        decision
    };
    for &s in &suppliers {
        selected.insert(s, decide(&mut c, rng, "SELECTS", s));
    }
    for &p in &projects {
        funded.insert(p, decide(&mut c, rng, "FUNDS", p));
    }
    let mut placed = HashMap::new();
    let orders: Vec<usize> = (0..22_000)
        .map(|i| {
            let item = rng.pick(&ITEMS);
            let order = c.node("Order", format!("Purchase order {}: {item}", 100_000 + i));
            // A few suppliers have thousands of orders.
            let supplier = suppliers[rng.skewed(suppliers.len())];
            let project = projects[rng.below(projects.len())];
            c.edge(order, "PLACED_WITH", supplier);
            c.edge(order, "FOR_PROJECT", project);
            c.edge(people[rng.below(people.len())], "REQUESTED", order);
            placed.insert(order, (supplier, project));
            order
        })
        .collect();
    let mut problems: HashMap<String, Vec<(usize, usize)>> = HashMap::new();
    for i in 0..14_000 {
        let (defect, item, site) = (rng.pick(&DEFECTS), rng.pick(&ITEMS), rng.pick(&SITES));
        let noise = (rng.pick(&NOISE), rng.pick(&NOISE));
        let ticket = c.node(
            "Ticket",
            format!("{defect} {item} at {site}. {} {}", noise.0, noise.1),
        );
        let order = orders[rng.below(orders.len())];
        c.edge(ticket, "ABOUT", order);
        c.edge(people[rng.below(people.len())], "OPENED", ticket);
        if i % 10 == 0 {
            decide(&mut c, rng, "SETTLES", ticket);
        }
        let key = format!("{defect} {item}|{site}");
        problems.entry(key).or_default().push((ticket, order));
    }
    let mut questions = vec![];
    // Of each topic one person is linked to 12 of 40 records, the others to one or so.
    for topic in TOPICS {
        let expert = people[rng.below(people.len())];
        for i in 0..40 {
            let who = match i % 10 {
                0..3 => expert,
                _ => people[rng.below(people.len())],
            };
            let (a, b) = (rng.pick(&NOISE), rng.pick(&NOISE));
            if i % 2 == 0 {
                let ticket = c.node("Ticket", format!("Question on {topic}. {a} {b}"));
                c.edge(who, "OPENED", ticket);
            } else {
                let document = c.node("Document", format!("Notes about {topic}. {a} {b}"));
                c.edge(document, "WRITTEN_BY", who);
            }
        }
        questions.push(Question {
            test: questions.len() % 2 == 1,
            hops: 0,
            text: format!("Who knows about {topic}?"),
            evidence: vec![expert],
        });
    }
    // Documents that sound like the questions.
    while c.nodes.len() < 50_000 {
        let document = c.node(
            "Document",
            format!(
                "Guide {}: {} {} {} {}",
                c.nodes.len(),
                rng.pick(&NOISE),
                rng.pick(&NOISE),
                rng.pick(&ITEMS),
                rng.pick(&SITES),
            ),
        );
        c.edge(document, "WRITTEN_BY", people[rng.below(people.len())]);
    }

    // Tickets only one of which fits the words of the question.
    let mut unique: Vec<_> = problems
        .into_iter()
        .filter(|(_, tickets)| tickets.len() == 1)
        .map(|(key, tickets)| (key, tickets[0]))
        .collect();
    unique.sort();
    let topics = questions.len();
    for round in 0..5 {
        let mut problem = || {
            let (key, (ticket, order)) = unique.swap_remove(rng.below(unique.len()));
            let (what, site) = key.split_once('|').expect("made above");
            (what.to_string(), site.to_string(), ticket, order)
        };
        let mut ask = |hops, text: String, evidence: Vec<usize>| {
            let i = questions.len() - topics;
            questions.push(Question {
                // The twelve kinds of question alternate between the halves.
                test: (i / 12 + i % 12) % 2 == 1,
                hops,
                text,
                evidence,
            })
        };
        let name = |node: usize| c.nodes[node].1.split(',').next().unwrap().to_string();
        let (what, site, ticket, order) = problem();
        ask(
            1,
            format!("Which order is the ticket about {what} at {site} for?"),
            vec![ticket, order],
        );
        let (what, site, ticket, order) = problem();
        let (supplier, _) = placed[&order];
        ask(
            2,
            format!("Which supplier delivered the {what} reported at {site}?"),
            vec![ticket, order, supplier],
        );
        let (what, site, ticket, order) = problem();
        let (_, project) = placed[&order];
        ask(
            2,
            format!("Which project is held up by the {what} at {site}?"),
            vec![ticket, order, project],
        );
        let (what, site, ticket, order) = problem();
        let (supplier, _) = placed[&order];
        ask(
            3,
            format!("What was the decision on the supplier behind the {what} at {site}?"),
            vec![ticket, order, supplier, selected[&supplier]],
        );
        let (what, site, ticket, order) = problem();
        let (_, project) = placed[&order];
        ask(
            3,
            format!("Who leads the project held up by the {what} at {site}?"),
            vec![ticket, order, project, leader[&project]],
        );
        let project = projects[37 + round * 151];
        ask(
            1,
            format!("Who leads {}?", name(project)),
            vec![project, leader[&project]],
        );
        let supplier = suppliers[3 + round * 211];
        ask(
            1,
            format!("What was the decision on the supplier {}?", name(supplier)),
            vec![supplier, selected[&supplier]],
        );
        let person = people[711 + round * 997];
        let team = team_of[&person];
        ask(
            1,
            format!("Which team is {} in?", name(person)),
            vec![person, team],
        );
        let project = projects[73 + round * 149];
        let decision = funded[&project];
        ask(
            2,
            format!("Who decided to fund {}?", name(project)),
            vec![project, decision, maker[&decision]],
        );
        let person = people[1_234 + round * 991];
        let mine = &owned[&team_of[&person]];
        ask(
            2,
            format!("Which projects does the team of {} own?", name(person)),
            [vec![person, team_of[&person]], mine.clone()].concat(),
        );
        let order = orders[4_321 + round * 3_333];
        let (supplier, _) = placed[&order];
        let decision = selected[&supplier];
        ask(
            3,
            format!(
                "Who decided on the supplier of purchase order {}?",
                &c.nodes[order].1[15..21]
            ),
            vec![order, supplier, decision, maker[&decision]],
        );
        let person = people[2_345 + round * 701];
        let mine = &owned[&team_of[&person]];
        let leads = mine.iter().map(|p| leader[p]).collect();
        ask(
            3,
            format!("Who leads the projects of the team of {}?", name(person)),
            [vec![person, team_of[&person]], mine.clone(), leads].concat(),
        );
    }
    (c, questions)
}

fn load(c: &Company, db: &Database) -> Result<()> {
    let nodes: Vec<_> = LABELS
        .iter()
        .map(|label| {
            serde_json::json!({"label": label, "properties": ["text"], "fulltext_fields": ["text"]})
        })
        .collect();
    let edges: Vec<_> = TYPES
        .iter()
        .map(|(kind, from, to)| {
            serde_json::json!({"type": kind, "from": {"label": from}, "to": {"label": to}})
        })
        .collect();
    let mapping: GraphMapping = serde_json::from_value(
        serde_json::json!({"version": "1", "nodes": nodes, "edges": edges}),
    )?;
    let catalog = db.apply_ontology(&mapping)?;
    let mut ids: Vec<NodeId> = vec![];
    for (at, batch) in c.nodes.chunks(5_000).enumerate() {
        let mut tx = db.begin();
        for (i, (label, text)) in batch.iter().enumerate() {
            let props = BTreeMap::from([("text".to_string(), Value::Str(text.clone()))]);
            let id = c.id(at * 5_000 + i);
            ids.push(merge_node(&mut tx, &catalog, label, &id, &props)?);
        }
        tx.commit()?;
    }
    for batch in c.edges.chunks(5_000) {
        let mut tx = db.begin();
        for &(from, kind, to) in batch {
            merge_edge(
                &mut tx,
                &catalog,
                ids[from],
                kind,
                ids[to],
                &BTreeMap::new(),
            )?;
        }
        tx.commit()?;
    }
    db.build_pending_indexes()?;
    Ok(())
}

fn strings(db: &Database, query: &str, params: BTreeMap<String, Value>) -> Vec<(String, f64)> {
    let out = execute(db, query, &params).unwrap_or_else(|e| panic!("{query}: {e}"));
    let rows = out.rows.into_iter().map(|row| match &row[..] {
        [Out::Value(Value::Str(id)), Out::Value(Value::Float(score))] => (id.clone(), *score),
        other => panic!("{other:?}"),
    });
    rows.collect()
}

fn text(s: &str) -> Value {
    Value::Str(s.into())
}

/// Full-text search over every label, `depth` of each, merged by score or by place.
fn words(db: &Database, question: &str, by_score: bool) -> Vec<String> {
    let clean: String = question
        .chars()
        .map(|c| if c.is_alphanumeric() { c } else { ' ' })
        .collect();
    let mut all: BTreeMap<String, f64> = BTreeMap::new();
    for label in LABELS {
        let hits = strings(
            db,
            "CALL db.index.fulltext.queryNodes($index, $text, {limit: 20}) YIELD node, score \
             RETURN node.entity_id, score",
            BTreeMap::from([
                ("index".into(), text(&format!("fulltext_{label}"))),
                ("text".into(), text(&clean)),
            ]),
        );
        for (place, (id, score)) in hits.into_iter().enumerate() {
            let score = if by_score {
                score
            } else {
                1.0 / (61.0 + place as f64)
            };
            all.insert(id, score);
        }
    }
    let mut all: Vec<_> = all.into_iter().collect();
    all.sort_by(|a, b| b.1.total_cmp(&a.1));
    all.into_iter().map(|(id, _)| id).collect()
}

/// The direct neighbours of each of the first `hits` hits, after the hit itself.
fn with_neighbours(db: &Database, found: &[String], hits: usize, hit_too: bool) -> Vec<String> {
    let mut out = vec![];
    for id in found.iter().take(hits) {
        if hit_too {
            out.push(id.clone());
        }
        let near = strings(
            db,
            "MATCH (a {entity_id: $id})--(b) RETURN DISTINCT b.entity_id, 0.0 LIMIT 20",
            BTreeMap::from([("id".into(), text(id))]),
        );
        out.extend(near.into_iter().map(|(id, _)| id));
    }
    // Then the other hits, if there is room left.
    out.extend(found.iter().cloned());
    out
}

fn context(db: &Database, question: &str, limit: usize, label: Option<&str>) -> Vec<String> {
    let labels = label
        .map(|l| format!(", labels: ['{l}']"))
        .unwrap_or_default();
    let rows = strings(
        db,
        &format!(
            "CALL db.context.query({{text: $text, limit: {limit}{labels}}}) YIELD node, score \
             RETURN node.entity_id, score"
        ),
        BTreeMap::from([("text".into(), text(question))]),
    );
    rows.into_iter().map(|(id, _)| id).collect()
}

/// The first `size` different records, only of `label` if one is given.
fn cut(found: Vec<String>, size: usize, label: Option<&str>) -> Vec<String> {
    let mut seen = HashSet::new();
    let of = label.map(|l| format!("{}-", l.to_lowercase()));
    found
        .into_iter()
        .filter(|id| of.as_ref().is_none_or(|of| id.starts_with(of)) && seen.insert(id.clone()))
        .take(size)
        .collect()
}

type Method<'a> = (&'a str, Box<dyn Fn(&str) -> Vec<String> + 'a>);

fn percent(sum: f64, n: usize) -> f64 {
    100.0 * sum / n.max(1) as f64
}

fn main() -> Result<()> {
    let (c, questions) = company(&mut Rng(7));
    let directory = tempfile::tempdir()?;
    let db = Database::open(
        directory.path(),
        &Resources::new(StoreConfig {
            cache_bytes: 256 << 20,
            memtable_bytes: 64 << 20,
            id_block: 1024,
            conflict_history_keys: 50_000,
            fulltext_build_threads: 0,
        }),
    )?;
    let started = Instant::now();
    load(&c, &db)?;
    println!(
        "{} records, {} relationships, loaded in {:.1?}",
        c.nodes.len(),
        c.edges.len(),
        started.elapsed()
    );
    let ids = |q: &Question| -> HashSet<String> { q.evidence.iter().map(|&n| c.id(n)).collect() };

    let misses = std::env::args().any(|arg| arg == "misses");

    const SIZE: usize = 20;
    let mut methods: Vec<Method> = vec![];
    for (name, by_score, hits) in [
        ("full-text, by place", false, 0),
        ("full-text, by score", true, 0),
        ("+ neighbours of 5, by place", false, 5),
        ("+ neighbours of 5, by score", true, 5),
        ("+ neighbours of 10, by score", true, 10),
    ] {
        let db = &db;
        let run = move |q: &str| with_neighbours(db, &words(db, q, by_score), hits, true);
        methods.push((name, Box::new(move |q| cut(run(q), SIZE, None))));
    }
    methods.push((
        "db.context.query",
        Box::new(|q| context(&db, q, SIZE, None)),
    ));
    for test in [false, true] {
        let half = if test { "test" } else { "dev" };
        println!("\n{half}: recall of the evidence in {SIZE} records (all of it found), %");
        println!("| method | 1 hop | 2 hops | 3 hops | all | bytes |\n|---|---|---|---|---|---|");
        for (name, run) in &methods {
            // By hops, and in place 0 the sum: recall, all of it found, questions.
            let (mut by, mut bytes) = ([(0.0, 0.0, 0); 4], 0);
            for q in questions.iter().filter(|q| q.hops > 0 && q.test == test) {
                let (want, got) = (ids(q), run(&q.text));
                let found = got.iter().filter(|id| want.contains(*id)).count();
                if misses && test && *name == "db.context.query" && found < want.len() {
                    println!("  {found} of {}: {}", want.len(), q.text);
                }
                for at in [q.hops, 0] {
                    by[at].0 += found as f64 / want.len() as f64;
                    by[at].1 += f64::from(found == want.len());
                    by[at].2 += 1;
                }
                let text = |id: &String| {
                    let node: usize = id.split_once('-').expect("as made").1.parse().unwrap();
                    c.nodes[node].1.len()
                };
                bytes += got.iter().map(text).sum::<usize>();
            }
            let cells = [1, 2, 3, 0].map(|at| {
                let (recall, all, n) = by[at];
                format!("{:.0} ({:.0})", percent(recall, n), percent(all, n))
            });
            println!("| {name} | {} | {} |", cells.join(" | "), bytes / by[0].2);
        }
    }

    const PEOPLE: usize = 5;
    let person = Some("Person");
    let linked = |q: &str| {
        // The people most of the first 20 hits lead to, the most linked first.
        let hits = words(&db, q, true);
        let near = with_neighbours(&db, &hits[..hits.len().min(20)], 20, false);
        let mut count = BTreeMap::<&String, usize>::new();
        for id in near.iter().filter(|id| id.starts_with("person-")) {
            *count.entry(id).or_default() += 1;
        }
        let mut by: Vec<_> = count.into_iter().collect();
        by.sort_by_key(|(_, n)| std::cmp::Reverse(*n));
        let first = by.into_iter().take(PEOPLE);
        first.map(|(id, _)| id.clone()).collect()
    };
    let experts: Vec<Method> = vec![
        (
            "full-text",
            Box::new(|q| cut(words(&db, q, true), PEOPLE, person)),
        ),
        (
            "+ neighbours of 20, in order",
            Box::new(|q| {
                let near = with_neighbours(&db, &words(&db, q, true), 20, true);
                cut(near, PEOPLE, person)
            }),
        ),
        (
            "+ neighbours of 20, the most linked first",
            Box::new(linked),
        ),
        (
            "db.context.query, labels: ['Person']",
            Box::new(|q| context(&db, q, PEOPLE, person)),
        ),
    ];
    for test in [false, true] {
        let half = if test { "test" } else { "dev" };
        println!("\n{half}: who knows about X, {PEOPLE} people for each question, %");
        println!("| method | the right one is first | among the {PEOPLE} |\n|---|---|---|");
        for (name, run) in &experts {
            let (mut first, mut among, mut n) = (0.0, 0.0, 0);
            for q in questions.iter().filter(|q| q.hops == 0 && q.test == test) {
                let (want, got) = (ids(q), run(&q.text));
                first += f64::from(got.first().is_some_and(|id| want.contains(id)));
                among += f64::from(got.iter().any(|id| want.contains(id)));
                n += 1;
            }
            println!(
                "| {name} | {:.0} | {:.0} |",
                percent(first, n),
                percent(among, n)
            );
        }
    }

    println!("\nlatency of one question, ms\n| method | p50 | p95 |\n|---|---|---|");
    for (name, run) in &methods {
        let mut took = vec![];
        for _ in 0..5 {
            for q in &questions {
                let started = Instant::now();
                run(&q.text);
                took.push(started.elapsed().as_secs_f64() * 1e3);
            }
        }
        took.sort_by(f64::total_cmp);
        let at = |p: usize| took[took.len() * p / 100];
        println!("| {name} | {:.1} | {:.1} |", at(50), at(95));
    }
    Ok(())
}
