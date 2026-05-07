import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import java.io.IOException;

public class AvgEUIMapper extends Mapper<LongWritable, Text, Text, Text> {

    private final Text outKey = new Text();
    private final Text outVal = new Text();

    @Override
    public void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {

        String line = value.toString().trim();
        if (line.startsWith("\"Data Year\"") || line.startsWith("Data Year")) return;

        String[] fields = parseCSV(line);
        if (fields.length < 21) return;

        // col 3=Reporting Status, 8=Community Area, 20=Site EUI
        String status  = fields[3].trim();
        String area    = fields[8].trim().toUpperCase();
        String euiStr  = fields[20].trim().replace(",", "");

        if (!status.equals("Submitted") && !status.equals("Submitted Data")) return;
        if (area.isEmpty() || euiStr.isEmpty()) return;

        try {
            double eui = Double.parseDouble(euiStr);
            if (eui <= 0 || eui > 2000) return;
            outKey.set(area);
            outVal.set(eui + ",1");
            context.write(outKey, outVal);
        } catch (NumberFormatException ignored) {}
    }

    private String[] parseCSV(String line) {
        String[] parts = line.split(",(?=(?:[^\"]*\"[^\"]*\")*[^\"]*$)");
        for (int i = 0; i < parts.length; i++) {
            parts[i] = parts[i].replaceAll("^\"|\"$", "");
        }
        return parts;
    }
}
