use super::*;

#[test]
fn a_pause_grows_with_conflicts_up_to_a_limit() {
    for (before, most) in [
        (0, 25),
        (1, 45),
        (4, 325),
        (5, 645),
        (63, 645),
        (u32::MAX, 645),
    ] {
        for _ in 0..50 {
            let pause = pause(before).as_millis();
            assert!((5..most).contains(&pause), "{before} conflicts: {pause} ms");
        }
    }
}
