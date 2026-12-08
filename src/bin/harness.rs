use std::process::ExitCode;

use pp_lab::scenarios;

fn number<T: std::str::FromStr>(text: &str, name: &str) -> Result<T, String> {
    text.parse()
        .map_err(|_| format!("аргумент {name}: ожидалось неотрицательное целое, получено {text:?}"))
}

fn error(error: std::io::Error) -> String {
    error.to_string()
}

fn run_queue(
    producers: usize,
    consumers: usize,
    items: u64,
    capacity: usize,
    bench: bool,
) -> Result<(), String> {
    let result = scenarios::queue(producers, consumers, items, capacity, false).map_err(error)?;
    if bench {
        let items = result.consumed;
        let seconds = result.elapsed.as_secs_f64().max(1e-9);
        let items_per_sec = items as f64 / seconds;
        println!(r#"{{"items":{items},"seconds":{seconds},"items_per_sec":{items_per_sec}}}"#);
    } else {
        let scenarios::QueueResult {
            produced,
            consumed,
            sum,
            expected_sum,
            ..
        } = result;
        println!(
            r#"{{"produced":{produced},"consumed":{consumed},"sum":{sum},"expected_sum":{expected_sum}}}"#
        );
    }
    Ok(())
}

fn run(args: &[&str]) -> Result<(), String> {
    match args {
        ["info"] => println!(r#"{{"lab":3,"language":"Rust","waiting":"park/unpark"}}"#),
        ["semaphore", threads, permits, iterations] => {
            let permits = number(permits, "permits")?;
            let scenarios::SemaphoreResult {
                total,
                expected,
                max_inside,
            } = scenarios::semaphore(number(threads, "T")?, permits, number(iterations, "N")?)
                .map_err(error)?;
            println!(
                r#"{{"total":{total},"expected":{expected},"max_inside":{max_inside},"permits":{permits}}}"#
            );
        }
        [
            command @ ("queue" | "bench-queue"),
            producers,
            consumers,
            items,
            capacity,
        ] => {
            run_queue(
                number(producers, "P")?,
                number(consumers, "C")?,
                number(items, "items")?,
                number(capacity, "capacity")?,
                *command == "bench-queue",
            )?;
        }
        ["stress", threads, items] => {
            let threads = number(threads, "T")?;
            run_queue(threads, threads, number(items, "N")?, 16, false)?;
        }
        ["barrier", threads, rounds] => {
            let threads = number(threads, "T")?;
            let rounds = number(rounds, "rounds")?;
            let scenarios::BarrierResult {
                leaders,
                violations,
            } = scenarios::barrier(threads, rounds).map_err(error)?;
            println!(
                r#"{{"leaders":{leaders},"violations":{violations},"rounds":{rounds},"threads":{threads},"expected_leaders":{rounds}}}"#
            );
        }
        ["latch", threads] => {
            let threads = number(threads, "T")?;
            let scenarios::LatchResult {
                completed,
                premature,
            } = scenarios::latch(threads).map_err(error)?;
            println!(r#"{{"threads":{threads},"completed":{completed},"premature":{premature}}}"#);
        }
        ["notify-storm", consumers, items] => {
            let expected = number(items, "items")?;
            let scenarios::QueueResult {
                consumed,
                notifications,
                ..
            } = scenarios::queue(1, number(consumers, "C")?, expected, 16, true).map_err(error)?;
            println!(
                r#"{{"consumed":{consumed},"expected":{expected},"notifications":{notifications}}}"#
            );
        }
        _ => {
            return Err("неизвестная команда или неверные аргументы\n\
            Использование:\n\
            harness info\n\
            harness semaphore <T> <permits> <N>\n\
            harness queue <P> <C> <items> <capacity>\n\
            harness barrier <T> <rounds>\n\
            harness latch <T>\n\
            harness notify-storm <C> <items>\n\
            harness stress <T> <N>\n\
            harness bench-queue <P> <C> <items> <capacity>"
                .into());
        }
    }
    Ok(())
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    match run(&args) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("ошибка: {error}");
            ExitCode::from(2)
        }
    }
}
