mod sacct;
mod sinfo;
mod squeue;
mod table;

#[allow(unused_imports)]
pub use sacct::{SacctField, parse_sacct_fields, print_sacct_jobs, print_sacct_jobs_delimited};
pub use sinfo::{SinfoField, parse_sinfo_fields, print_sinfo};
pub(crate) use squeue::elapsed_seconds;
pub use squeue::{SqueueField, parse_squeue_fields, print_squeue_jobs};

fn parse_percent_tokens(spec: &str) -> std::result::Result<Vec<char>, String> {
    let mut tokens = Vec::new();
    let mut chars = spec.chars();
    while let Some(ch) = chars.next() {
        if ch != '%' {
            continue;
        }
        let code = chars.next().ok_or("incomplete format token")?;
        if code == '%' {
            continue;
        }
        if !code.is_ascii_alphabetic() {
            return Err("format widths and alignment are unsupported".into());
        }
        tokens.push(code);
    }
    Ok(tokens)
}

pub(crate) fn print_percent(
    spec: &str,
    headers: Vec<String>,
    rows: impl IntoIterator<Item = Vec<String>>,
    noheader: bool,
) {
    let render = |values: &[String]| {
        let mut values = values.iter();
        let mut result = String::new();
        let mut chars = spec.chars();
        while let Some(ch) = chars.next() {
            if ch == '%' {
                if chars.next() == Some('%') {
                    result.push('%');
                } else if let Some(value) = values.next() {
                    result.push_str(value);
                }
            } else {
                result.push(ch);
            }
        }
        result
    };
    if !noheader {
        println!("{}", render(&headers));
    }
    for row in rows {
        println!("{}", render(&row));
    }
}

pub(crate) fn print_named(
    headers: Vec<String>,
    rows: impl IntoIterator<Item = Vec<String>>,
    noheader: bool,
    maximum: bool,
) {
    let render = |values: &[String]| {
        values
            .iter()
            .map(|value| {
                let value = if maximum {
                    value.chars().take(20).collect::<String>()
                } else {
                    value.clone()
                };
                format!("{value:<20}")
            })
            .collect::<String>()
    };
    if !noheader {
        println!("{}", render(&headers));
    }
    for row in rows {
        println!("{}", render(&row));
    }
}

#[cfg(test)]
mod tests {
    use super::{
        SacctField, SinfoField, SqueueField, parse_sacct_fields, parse_sinfo_fields,
        parse_squeue_fields, table::format_cell,
    };

    #[test]
    fn default_sacct_fields_match_expected_order() {
        let fields = parse_sacct_fields(None).expect("default fields");
        assert!(matches!(
            fields.as_slice(),
            [
                SacctField::JobId,
                SacctField::JobName,
                SacctField::Partition,
                SacctField::Account,
                SacctField::AllocCpus,
                SacctField::State,
                SacctField::ExitCode
            ]
        ));
    }

    #[test]
    fn default_squeue_fields_match_expected_order() {
        let fields = parse_squeue_fields(None, false).expect("default fields");
        assert!(matches!(
            fields.as_slice(),
            [
                SqueueField::JobId,
                SqueueField::Partition,
                SqueueField::Name,
                SqueueField::User,
                SqueueField::StateCompact,
                SqueueField::Time,
                SqueueField::NumNodes,
                SqueueField::NodeListReason
            ]
        ));
    }

    #[test]
    fn long_squeue_fields_expand_default_view() {
        let fields = parse_squeue_fields(None, true).expect("long fields");
        assert!(matches!(
            fields.as_slice(),
            [
                SqueueField::JobId,
                SqueueField::Partition,
                SqueueField::Name,
                SqueueField::User,
                SqueueField::State,
                SqueueField::Time,
                SqueueField::TimeLimit,
                SqueueField::NumNodes,
                SqueueField::NodeListReason
            ]
        ));
    }

    #[test]
    fn parses_custom_sacct_field_list() {
        let fields = parse_sacct_fields(Some("JobID,State,Elapsed")).expect("custom fields");
        assert!(matches!(
            fields.as_slice(),
            [SacctField::JobId, SacctField::State, SacctField::Elapsed]
        ));
    }

    #[test]
    fn parses_custom_squeue_field_list() {
        let fields = parse_squeue_fields(Some("JobID,Name,StateCompact,Reason"), false)
            .expect("custom fields");
        assert!(matches!(
            fields.as_slice(),
            [
                SqueueField::JobId,
                SqueueField::Name,
                SqueueField::StateCompact,
                SqueueField::Reason
            ]
        ));
    }

    #[test]
    fn parses_percent_style_format_lists() {
        let squeue = parse_squeue_fields(Some("%i %P %j %u %t %M %R"), false).expect("squeue");
        assert_eq!(squeue.len(), 7);

        assert!(parse_sacct_fields(Some("%i %F")).is_err());

        let sinfo = parse_sinfo_fields(Some("%P %N %t %f %G"), false).expect("sinfo");
        assert_eq!(sinfo.len(), 5);
    }

    #[test]
    fn parses_squeue_start_time_field() {
        let fields = parse_squeue_fields(Some("%i %S %R"), false).expect("squeue");
        assert!(matches!(
            fields.as_slice(),
            [
                SqueueField::JobId,
                SqueueField::StartTime,
                SqueueField::NodeListReason
            ]
        ));
    }

    #[test]
    fn parses_custom_sinfo_field_list() {
        let fields = parse_sinfo_fields(
            Some("Partition,NodeHost,StateCompact,Features,GresUsed"),
            false,
        )
        .expect("custom fields");
        assert!(matches!(
            fields.as_slice(),
            [
                SinfoField::Partition,
                SinfoField::Hostnames,
                SinfoField::State,
                SinfoField::Features,
                SinfoField::GresUsed
            ]
        ));
    }

    #[test]
    fn long_sinfo_fields_expand_default_view() {
        let fields = parse_sinfo_fields(None, true).expect("long fields");
        assert_eq!(fields.first().unwrap().header(), "PARTITION");
        assert!(fields.iter().any(|field| field.header() == "JOB_SIZE"));
        assert!(fields.iter().any(|field| field.header() == "OVERSUBS"));
    }

    #[test]
    fn formats_cells_with_fixed_width() {
        assert_eq!(format_cell("6", 5, true), "    6");
        assert_eq!(format_cell("gpu", 9, false), "gpu      ");
        assert_eq!(format_cell("CANCELLED", 10, false), "CANCELLED ");
    }
}
