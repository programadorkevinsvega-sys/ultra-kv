use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use anyhow::{Result, bail};

pub fn write_line_chart(
    path: &Path,
    title: &str,
    x_label: &str,
    y_label: &str,
    series: &BTreeMap<String, Vec<(f64, f64)>>,
) -> Result<()> {
    let width = 960.0;
    let height = 560.0;
    let margin_left = 90.0;
    let margin_right = 30.0;
    let margin_top = 55.0;
    let margin_bottom = 70.0;
    let plot_w = width - margin_left - margin_right;
    let plot_h = height - margin_top - margin_bottom;

    let mut all_points = Vec::<(f64, f64)>::new();
    for points in series.values() {
        for point in points {
            if !point.0.is_finite() || !point.1.is_finite() {
                bail!("chart points must be finite");
            }
            all_points.push(*point);
        }
    }
    if all_points.is_empty() {
        all_points.push((0.0, 0.0));
    }

    let x_min = all_points
        .iter()
        .map(|(x, _)| *x)
        .fold(f64::INFINITY, |a, b| a.min(b));
    let x_max = all_points
        .iter()
        .map(|(x, _)| *x)
        .fold(f64::NEG_INFINITY, |a, b| a.max(b));
    let y_min = 0.0;
    let y_max = all_points
        .iter()
        .map(|(_, y)| *y)
        .fold(f64::NEG_INFINITY, |a, b| a.max(b))
        .max(1.0)
        * 1.08;

    let x_span = if (x_max - x_min).abs() < f64::EPSILON {
        1.0
    } else {
        x_max - x_min
    };
    // y_max is at least 1.08, while the chart baseline is always zero.
    let y_span = y_max - y_min;

    let colors = [
        "#2563eb", "#dc2626", "#16a34a", "#9333ea", "#0f766e", "#ca8a04", "#0891b2", "#475569",
    ];

    let mut svg = String::new();
    svg.push_str(&format!(
        "<svg xmlns=\"http://www.w3.org/2000/svg\" width=\"{width}\" height=\"{height}\" viewBox=\"0 0 {width} {height}\">"
    ));
    svg.push_str("<rect width=\"100%\" height=\"100%\" fill=\"#ffffff\"/>");
    svg.push_str(&format!(
        "<text x=\"{}\" y=\"32\" font-size=\"22\" font-family=\"monospace\" fill=\"#0f172a\">{}</text>",
        margin_left,
        escape_xml(title)
    ));

    let x0 = margin_left;
    let y0 = margin_top + plot_h;
    let x1 = margin_left + plot_w;
    let y1 = margin_top;
    svg.push_str(&format!(
        "<line x1=\"{x0}\" y1=\"{y0}\" x2=\"{x1}\" y2=\"{y0}\" stroke=\"#0f172a\" stroke-width=\"1.5\"/>"
    ));
    svg.push_str(&format!(
        "<line x1=\"{x0}\" y1=\"{y0}\" x2=\"{x0}\" y2=\"{y1}\" stroke=\"#0f172a\" stroke-width=\"1.5\"/>"
    ));

    for tick in 0..=6 {
        let ratio = tick as f64 / 6.0;
        let y = margin_top + plot_h - (plot_h * ratio);
        let value = y_min + (y_span * ratio);
        svg.push_str(&format!(
            "<line x1=\"{}\" y1=\"{}\" x2=\"{}\" y2=\"{}\" stroke=\"#cbd5e1\" stroke-width=\"1\"/>",
            margin_left,
            y,
            margin_left + plot_w,
            y
        ));
        svg.push_str(&format!(
            "<text x=\"{}\" y=\"{}\" font-size=\"11\" font-family=\"monospace\" fill=\"#334155\" text-anchor=\"end\">{:.2}</text>",
            margin_left - 8.0,
            y + 4.0,
            value
        ));
    }

    for tick in 0..=6 {
        let ratio = tick as f64 / 6.0;
        let x = margin_left + (plot_w * ratio);
        let value = x_min + (x_span * ratio);
        svg.push_str(&format!(
            "<line x1=\"{}\" y1=\"{}\" x2=\"{}\" y2=\"{}\" stroke=\"#cbd5e1\" stroke-width=\"1\"/>",
            x,
            margin_top,
            x,
            margin_top + plot_h
        ));
        svg.push_str(&format!(
            "<text x=\"{}\" y=\"{}\" font-size=\"11\" font-family=\"monospace\" fill=\"#334155\" text-anchor=\"middle\">{:.0}</text>",
            x,
            margin_top + plot_h + 20.0,
            value
        ));
    }

    svg.push_str(&format!(
        "<text x=\"{}\" y=\"{}\" font-size=\"12\" font-family=\"monospace\" fill=\"#0f172a\" text-anchor=\"middle\">{}</text>",
        margin_left + (plot_w / 2.0),
        height - 18.0,
        escape_xml(x_label)
    ));
    svg.push_str(&format!(
        "<text x=\"20\" y=\"{}\" transform=\"rotate(-90,20,{})\" font-size=\"12\" font-family=\"monospace\" fill=\"#0f172a\" text-anchor=\"middle\">{}</text>",
        margin_top + (plot_h / 2.0),
        margin_top + (plot_h / 2.0),
        escape_xml(y_label)
    ));

    let mut legend_y = margin_top + 8.0;
    for (idx, (name, points)) in series.iter().enumerate() {
        let color = colors[idx % colors.len()];
        let mut polyline = String::new();
        for (x_raw, y_raw) in points {
            let x = margin_left + ((*x_raw - x_min) / x_span) * plot_w;
            let y = margin_top + plot_h - ((*y_raw - y_min) / y_span) * plot_h;
            polyline.push_str(format!("{:.2},{:.2} ", x, y).as_str());
            svg.push_str(&format!(
                "<circle cx=\"{:.2}\" cy=\"{:.2}\" r=\"2.5\" fill=\"{}\"/>",
                x, y, color
            ));
        }
        svg.push_str(&format!(
            "<polyline points=\"{}\" fill=\"none\" stroke=\"{}\" stroke-width=\"2.0\"/>",
            polyline.trim(),
            color
        ));

        svg.push_str(&format!(
            "<rect x=\"{}\" y=\"{}\" width=\"10\" height=\"10\" fill=\"{}\"/>",
            width - 220.0,
            legend_y - 8.0,
            color
        ));
        svg.push_str(&format!(
            "<text x=\"{}\" y=\"{}\" font-size=\"12\" font-family=\"monospace\" fill=\"#0f172a\">{}</text>",
            width - 204.0,
            legend_y,
            escape_xml(name)
        ));
        legend_y += 18.0;
    }

    svg.push_str("</svg>");
    if let Err(error) = fs::write(path, svg) {
        return Err(anyhow::anyhow!(
            "write svg chart {}: {error}",
            path.display()
        ));
    }
    Ok(())
}

fn escape_xml(raw: &str) -> String {
    let mut escaped = String::with_capacity(raw.len());
    for character in raw.chars() {
        match character {
            '&' => escaped.push_str("&amp;"),
            '<' => escaped.push_str("&lt;"),
            '>' => escaped.push_str("&gt;"),
            '"' => escaped.push_str("&quot;"),
            '\'' => escaped.push_str("&apos;"),
            _ => escaped.push(character),
        }
    }
    escaped
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]
    use std::collections::BTreeMap;
    use std::fs;

    use super::write_line_chart;

    #[test]
    fn chart_renders_series_constant_axes_and_escaped_labels() {
        let temp = tempfile::tempdir().expect("temporary chart directory");
        let path = temp.path().join("chart.svg");
        let mut series = BTreeMap::new();
        series.insert("engine<&\"'>".to_string(), vec![(2.0, 0.0), (2.0, 4.0)]);

        write_line_chart(&path, "title<&\"'>", "clients<&", "ops>\"", &series)
            .expect("render chart");

        let svg = fs::read_to_string(path).expect("read chart");
        assert!(svg.starts_with("<svg"));
        assert!(svg.ends_with("</svg>"));
        assert!(svg.contains("title&lt;&amp;&quot;&apos;&gt;"));
        assert!(svg.contains("engine&lt;&amp;&quot;&apos;&gt;"));
        assert!(svg.contains("clients&lt;&amp;"));
        assert!(svg.contains("ops&gt;&quot;"));
        assert_eq!(svg.matches("<circle").count(), 2);
    }

    #[test]
    fn empty_chart_uses_safe_default_axes() {
        let temp = tempfile::tempdir().expect("temporary chart directory");
        let path = temp.path().join("empty.svg");

        write_line_chart(&path, "empty", "x", "y", &BTreeMap::new()).expect("render empty chart");

        let svg = fs::read_to_string(path).expect("read chart");
        assert!(svg.contains(">0.00</text>"));
        assert!(!svg.contains("<polyline"));
    }

    #[test]
    fn non_finite_points_and_unwritable_paths_are_rejected() {
        let temp = tempfile::tempdir().expect("temporary chart directory");
        let mut series = BTreeMap::new();
        series.insert("invalid".to_string(), vec![(f64::NAN, 1.0)]);
        assert!(
            write_line_chart(&temp.path().join("invalid.svg"), "x", "x", "y", &series).is_err()
        );

        series.insert("invalid".to_string(), vec![(1.0, f64::INFINITY)]);
        assert!(
            write_line_chart(&temp.path().join("infinite.svg"), "x", "x", "y", &series).is_err()
        );

        series.insert("valid".to_string(), vec![(1.0, 1.0), (2.0, 2.0)]);
        assert!(
            write_line_chart(
                &temp.path().join("missing").join("chart.svg"),
                "x",
                "x",
                "y",
                &series,
            )
            .is_err()
        );
    }
}
