fn main() {
    #[cfg(feature = "lalr")]
    lalrpop::process_src().unwrap();
}
