//! Slash command catalog and parser, modelled on maki-acp's commands module.

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Command {
    pub name: &'static str,
    pub description: &'static str,
}

pub const PEER_COMMANDS: [Command; 4] = [
    Command {
        name: "/peer",
        description: "List live peers, send a note, or broadcast to peers in this directory",
    },
    Command {
        name: "/peer_list",
        description: "List live peers",
    },
    Command {
        name: "/peer_send",
        description: "Send a note to one peer: /peer_send <peer> <text>",
    },
    Command {
        name: "/peer_broadcast",
        description: "Send a note to every peer: /peer_broadcast [same_dir] <text>",
    },
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Invocation {
    List,
    Cwd,
    Send { target: String, body: String },
    Broadcast { same_dir_only: bool, body: String },
    Help,
}

pub fn parse(text: &str) -> Option<Invocation> {
    let text = text.trim();
    let rest = text
        .strip_prefix("/peer")
        .or_else(|| text.strip_prefix("peer_"))?;
    let rest = rest.trim();
    let (name, args) = rest.split_once(' ').unwrap_or((rest, ""));
    match name {
        "" | "help" => Some(Invocation::Help),
        "list" | "_list" => Some(Invocation::List),
        "cwd" | "_cwd" => Some(Invocation::Cwd),
        "send" | "_send" => {
            let (target, body) = args.split_once(' ')?;
            Some(Invocation::Send {
                target: target.to_owned(),
                body: body.trim().to_owned(),
            })
        }
        "broadcast" | "_broadcast" => {
            let (same_dir_only, body) = match args.strip_prefix("same_dir ") {
                Some(body) => (true, body.trim()),
                None => (false, args.trim()),
            };
            (!body.is_empty()).then(|| Invocation::Broadcast {
                same_dir_only,
                body: body.to_owned(),
            })
        }
        _ => None,
    }
}
