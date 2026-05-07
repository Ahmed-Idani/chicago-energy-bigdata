import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import java.io.IOException;
import java.util.Map;
import java.util.TreeMap;

public class TopNMapper extends Mapper<LongWritable, Text, Text, Text> {

    private static final int N = 10;
    // TreeMap keeps entries sorted by key (GHG value) — cheapest way to maintain a running top-N
    private final TreeMap<Double, String> localTop = new TreeMap<>();

    @Override
    public void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {

        String line = value.toString().trim();
        if (line.startsWith("\"Data Year\"") || line.startsWith("Data Year")) return;

        String[] fields = parseCSV(line);
        if (fields.length < 25) return;

        // col 0=Data Year, 2=Property Name, 3=Status, 4=Address, 9=Type, 24=GHG Emissions
        String status = fields[3].trim();
        if (!status.equals("Submitted") && !status.equals("Submitted Data")) return;

        String ghgStr = fields[24].trim().replace(",", "");
        if (ghgStr.isEmpty()) return;

        try {
            double ghg = Double.parseDouble(ghgStr);
            if (ghg <= 0) return;

            localTop.put(ghg, fields[0].trim() + "|" + fields[2].trim()
                             + "|" + fields[4].trim() + "|" + fields[9].trim());

            if (localTop.size() > N) localTop.pollFirstEntry();

        } catch (NumberFormatException ignored) {}
    }

    @Override
    protected void cleanup(Context context) throws IOException, InterruptedException {
        // Single key forces all candidates into one Reducer for a consistent global ranking
        Text globalKey = new Text("TOP_N");
        for (Map.Entry<Double, String> e : localTop.entrySet()) {
            context.write(globalKey, new Text(String.format("%.2f|%s", e.getKey(), e.getValue())));
        }
    }

    private String[] parseCSV(String line) {
        String[] parts = line.split(",(?=(?:[^\"]*\"[^\"]*\")*[^\"]*$)");
        for (int i = 0; i < parts.length; i++) {
            parts[i] = parts[i].replaceAll("^\"|\"$", "");
        }
        return parts;
    }
}
