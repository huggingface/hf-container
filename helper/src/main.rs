use clap::Parser;
use hf_container_helper::containerd::Store;
use hf_container_helper::op::Op;
use tracing_subscriber::EnvFilter;

/// musl's allocator maps and unmaps every large buffer: transfers spent most of their CPU in it.
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// The data plane of `hf containers`, run by the CLI as a container next to the Docker daemon.
#[derive(Parser)]
#[command(name = "hf-container-helper", version)]
struct Cli {
    /// containerd's socket, for ops on the daemon's image store (OCI layout ops and `copy` run
    /// without it).
    #[arg(long, requires_all = ["namespace", "snapshotter"])]
    containerd: Option<String>,
    #[arg(long, requires = "containerd")]
    namespace: Option<String>,
    #[arg(long, requires = "containerd")]
    snapshotter: Option<String>,
    /// No host on stdin (a Hugging Face Job): the token is `HF_TOKEN`, the source's login
    /// `HF_CONTAINER_SOURCE_LOGIN`, and the op runs to the end.
    #[arg(long)]
    hostless: bool,
    #[command(subcommand)]
    op: Op,
}

impl Cli {
    fn store(&self) -> Option<Store> {
        Some(Store {
            address: self.containerd.clone()?,
            namespace: self.namespace.clone()?,
            snapshotter: self.snapshotter.clone()?,
        })
    }
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(EnvFilter::try_from_env("HF_CONTAINER_LOG").unwrap_or_else(|_| EnvFilter::new("warn")))
        .init();
    let cli = Cli::parse();
    let store = cli.store();
    let code = match cli.op.execute(store, cli.hostless).await {
        Ok(()) => 0,
        Err(e) => {
            eprintln!("error: {e:#}");
            1
        }
    };
    // Without waiting for the runtime: a blocking stdin read never returns while the host waits.
    std::process::exit(code);
}

#[cfg(test)]
mod tests {
    use clap::CommandFactory;

    use super::*;

    fn parse(args: &[&str]) -> Cli {
        Cli::try_parse_from(std::iter::once("hf-container-helper").chain(args.iter().copied())).unwrap()
    }

    /// The command lines the CLI sends (see tests/test_helper.py).
    #[test]
    fn cli_command_lines() {
        let store =
            ["--containerd", "/run/hf-container/containerd.sock", "--namespace", "moby", "--snapshotter", "overlayfs"];
        let cli =
            parse(&[&store[..], &["pull", "cr.hf.co/a/b:v1", "--platform", "linux/arm64", "--if-stale"]].concat());
        assert_eq!(cli.store().unwrap().namespace, "moby");
        assert!(
            matches!(cli.op, Op::Pull { if_stale: true, output: None, ref platform, .. } if platform == "linux/arm64")
        );
        // Set by the CLI in the helper's environment, which older helpers ignore (see below).
        let pull = Cli::command().find_subcommand("pull").unwrap().clone();
        let asked = pull.get_arguments().find(|a| a.get_id() == "platform_asked").unwrap();
        assert_eq!(asked.get_env(), Some(std::ffi::OsStr::new("HF_CONTAINER_PLATFORM_ASKED")));

        let cli = parse(&[
            "pull",
            "cr.hf.co/a/b:v1",
            "--platform",
            "linux/amd64",
            "--output",
            "/layout",
            "--owner",
            "1000:1000",
        ]);
        assert!(cli.store().is_none());
        assert!(matches!(cli.op, Op::Pull { output: Some(_), owner: Some(ref o), .. } if o == "1000:1000"));

        let cli = parse(&["push", "cr.hf.co/a/b:v1", "--from", "oci:/layout", "--preserve-digests"]);
        assert!(matches!(cli.op, Op::Push { ref from, preserve_digests: true, .. } if from == "oci:/layout"));

        let cli = parse(&["copy", "--preserve-digests", "--", "--busybox", "cr.hf.co/a/b"]);
        assert!(cli.store().is_none() && !cli.hostless);
        assert!(parse(&["--hostless", "copy", "busybox", "cr.hf.co/a/b"]).hostless);
        assert!(matches!(cli.op, Op::Copy { ref source, preserve_digests: true, .. } if source == "--busybox"));

        let cli = parse(&[&store[..], &["serve", "cr.hf.co/a/b"]].concat());
        assert!(matches!(cli.op, Op::Serve { .. }));

        let d = format!("cr.hf.co/a/b@sha256:{}", "a".repeat(64));
        let cli = parse(&["remove", &d]);
        assert!(matches!(cli.op, Op::Remove { ref images, with_image: false } if *images == [d.clone()]));

        let cli = parse(&["remove", "cr.hf.co/a/b:v1", &d, "--image"]);
        assert!(
            matches!(cli.op, Op::Remove { ref images, with_image: true } if *images == ["cr.hf.co/a/b:v1".to_string(), d.clone()])
        );

        assert!(
            Cli::try_parse_from(["hf-container-helper", "pull", "x", "--platform", "p", "--owner", "0:0"]).is_err()
        );
    }

    /// The CLI sends `HF_CONTAINER_PLATFORM_ASKED=1`. Clap reads the process environment, and setting it
    /// here would race the other tests: this test runs itself again in a child process with it set.
    #[test]
    fn the_platform_asked_variable_reads_as_the_cli_sends_it() {
        let name = "tests::the_platform_asked_variable_reads_as_the_cli_sends_it";
        if let Ok(value) = std::env::var("HF_CONTAINER_PLATFORM_ASKED") {
            let cli = parse(&["pull", "cr.hf.co/a/b:v1", "--platform", "linux/arm64", "--if-stale"]);
            assert!(matches!(cli.op, Op::Pull { platform_asked, .. } if platform_asked == (value == "1")));
            return;
        }
        for value in ["1", "0"] {
            let child = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", name, "--quiet"])
                .env("HF_CONTAINER_PLATFORM_ASKED", value)
                .output()
                .unwrap();
            assert!(child.status.success(), "{value}: {}", String::from_utf8_lossy(&child.stdout));
            assert!(String::from_utf8_lossy(&child.stdout).contains("1 passed"), "{value}: the child ran no test");
        }
    }
}
