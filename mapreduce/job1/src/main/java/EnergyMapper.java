import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import java.io.IOException;

public class EnergyMapper extends Mapper<LongWritable, Text, Text, IntWritable> {

    private static final IntWritable ONE = new IntWritable(1);
    private final Text outKey = new Text();

    @Override
    public void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {

        String line = value.toString().trim();
        if (line.startsWith("\"Data Year\"") || line.startsWith("Data Year")) return;

        String[] fields = parseCSV(line);
        if (fields.length < 10) return;

        // col 0=Data Year, 3=Reporting Status, 9=Primary Property Type
        String year   = fields[0].trim();
        String status = fields[3].trim();
        String type   = fields[9].trim();

        if (!status.equals("Submitted") && !status.equals("Submitted Data")) return;
        if (type.isEmpty()) return;

        outKey.set(year + "_" + type);
        context.write(outKey, ONE);
    }

    // CSV fields are quoted - standard split() breaks on commas inside values
    private String[] parseCSV(String line) {
        String[] parts = line.split(",(?=(?:[^\"]*\"[^\"]*\")*[^\"]*$)");
        for (int i = 0; i < parts.length; i++) {
            parts[i] = parts[i].replaceAll("^\"|\"$", "");
        }
        return parts;
    }
}
