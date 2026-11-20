use std::{
    io::{ErrorKind, Write},
    process::{Command, Stdio},
};

const CLI: &str = env!("CARGO_BIN_EXE_twilight-agent");

#[test]
fn shell_completions_are_available_before_configuration_and_server_startup() {
    for shell in ["bash", "zsh", "fish", "powershell", "elvish"] {
        let output = Command::new(CLI)
            // An executable is deliberately invalid as a JSON config file.
            .args(["--config", CLI, "completions", shell])
            .env("TWILIGHT_AGENT_RPC", "invalid-url")
            .env("TWILIGHT_AGENT_CONTEXT_WINDOW", "invalid-number")
            .output()
            .unwrap();
        assert!(output.status.success(), "{shell}: {output:?}");
        assert!(output.stderr.is_empty(), "{shell}: {output:?}");
        let script = String::from_utf8(output.stdout).unwrap();
        let options = if shell == "fish" {
            ["-l config", "-l session", "-l yes"]
        } else {
            ["--config", "--session", "--yes"]
        };
        for expected in ["twilight-agent", "resume"].into_iter().chain(options) {
            assert!(script.contains(expected), "{shell} is missing {expected}");
        }
    }
}

#[test]
fn completion_command_documents_shells_and_rejects_invalid_arguments() {
    let help = Command::new(CLI)
        .args(["completions", "--help"])
        .output()
        .unwrap();
    assert!(help.status.success());
    let text = String::from_utf8(help.stdout).unwrap();
    for shell in ["bash", "zsh", "fish", "powershell", "elvish"] {
        assert!(text.contains(shell), "help is missing {shell}");
    }
    for arguments in [vec!["completions"], vec!["completions", "unknown-shell"]] {
        let output = Command::new(CLI).args(arguments).output().unwrap();
        assert_eq!(output.status.code(), Some(2));
        assert!(output.stdout.is_empty());
        assert!(!output.stderr.is_empty());
    }
}

#[test]
fn bash_completes_nested_commands_and_options_for_the_hyphenated_binary_name() {
    let script = Command::new(CLI)
        .args(["completions", "bash"])
        .output()
        .unwrap();
    assert!(script.status.success());
    let mut shell = match Command::new("bash")
        .args([
            "--noprofile",
            "--norc",
            "-c",
            r#"
source /dev/stdin
registration=$(complete -p twilight-agent)
[[ $registration =~ -F[[:space:]]+([^[:space:]]+) ]] || exit 1
completion_function=${BASH_REMATCH[1]}
while IFS='|' read -r line expected; do
    read -r -a COMP_WORDS <<< "$line"
    COMP_CWORD=$((${#COMP_WORDS[@]} - 1))
    COMP_LINE=$line
    COMP_POINT=${#COMP_LINE}
    "$completion_function" twilight-agent "${COMP_WORDS[COMP_CWORD]}" "${COMP_WORDS[COMP_CWORD-1]}"
    if [[ " ${COMPREPLY[*]} " != *" $expected "* ]]; then
        printf 'Missing %s for %s\n' "$expected" "$line" >&2
        exit 1
    fi
done <<'CASES'
twilight-agent res|resume
twilight-agent --ses|--session
twilight-agent config sh|show
twilight-agent run --j|--json
twilight-agent completions z|zsh
twilight-agent resume --ses|--session
CASES
"#,
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
    {
        Ok(shell) => shell,
        Err(error) if error.kind() == ErrorKind::NotFound => return,
        Err(error) => panic!("could not start Bash: {error}"),
    };
    shell
        .stdin
        .take()
        .unwrap()
        .write_all(&script.stdout)
        .unwrap();
    let result = shell.wait_with_output().unwrap();
    assert!(result.status.success(), "{result:?}");
}
