import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;
import java.io.IOException;

public class AvgEUIReducer extends Reducer<Text, Text, Text, Text> {

    @Override
    public void reduce(Text key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {

        double sum = 0.0;
        int count  = 0;

        for (Text val : values) {
            String[] parts = val.toString().split(",");
            sum   += Double.parseDouble(parts[0]);
            count += Integer.parseInt(parts[1]);
        }

        if (count == 0) return;

        context.write(key, new Text(
            String.format("%.2f kBtu/sq ft  (%d buildings)", sum / count, count)
        ));
    }
}
