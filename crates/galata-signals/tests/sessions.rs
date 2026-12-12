//! The session rule against `py/signals/sessions.py`: every UTC hour of two
//! years, as `py/signals/tests/write_session_fixture.py` wrote them.

use galata_signals::sessions::{self, Closures};

const HOUR: i64 = 3_600_000_000;

#[test]
fn every_hour_of_two_years_is_answered_as_the_python_rule_answers_it() {
    let text = include_str!("fixture/expected/globex_external_hours.txt");
    let closed = Closures::built_in();
    let (mut hours, mut external) = (0, 0);
    for line in text.lines().filter(|l| !l.starts_with('#')) {
        let (date, answers) = line.split_once(' ').unwrap();
        let day = format!("{date}T00:00:00Z")
            .parse::<jiff::Timestamp>()
            .unwrap()
            .as_microsecond();
        assert_eq!(answers.len(), 24, "{line}");
        for (h, want) in answers.chars().enumerate() {
            let got = sessions::external(day + h as i64 * HOUR, closed).unwrap();
            assert_eq!(got, want == '1', "{date} {h:02}:00 UTC");
            // Constant over the hour: its last minute answers the same.
            let late = sessions::external(day + h as i64 * HOUR + 59 * 60_000_000, closed);
            assert_eq!(late.unwrap(), got, "{date} {h:02}:59 UTC");
            let share = sessions::external_share(
                day + h as i64 * HOUR,
                day + (h as i64 + 1) * HOUR,
                closed,
            );
            assert_eq!(share.unwrap(), if got { 1.0 } else { 0.0 });
            hours += 1;
            external += usize::from(got);
        }
    }
    assert_eq!(hours, 730 * 24);
    assert!(external > 11_000 && external < 13_000, "{external}");
}
