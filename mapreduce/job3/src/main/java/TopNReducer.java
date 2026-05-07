import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;
import java.io.IOException;
import java.util.Map;
import java.util.TreeMap;

public class TopNReducer extends Reducer<Text, Text, Text, Text> {

    private static final int N = 10;

    @Override
    public void reduce(Text key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {

        TreeMap<Double, String> globalTop = new TreeMap<>();

        for (Text val : values) {
            String[] parts = val.toString().split("\\|", 2);
            if (parts.length < 2) continue;
            try {
                double ghg = Double.parseDouble(parts[0]);
                globalTop.put(ghg, parts[1]);
                if (globalTop.size() > N) globalTop.pollFirstEntry();
            } catch (NumberFormatException ignored) {}
        }

        int rank = 1;
        for (Map.Entry<Double, String> e : globalTop.descendingMap().entrySet()) {
            String[] info = e.getValue().split("\\|");
            String name   = info.length > 1 && !info[1].isEmpty() ? info[1] : "(unnamed)";
            String type   = info.length > 3 ? info[3] : "";
            String year   = info.length > 0 ? info[0] : "";

            context.write(new Text(String.format(
                "Rank %2d | %10.0f tCO2e | %-35s | %-30s | %s",
                rank++, e.getKey(), name, type, year
            )), new Text(""));
        }
    }
}
