import java.io.IOException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class ProductRevenue {

    public static class RevenueMapper
            extends Mapper<Object, Text, Text, DoubleWritable> {

        public void map(Object key, Text value, Context context)
                throws IOException, InterruptedException {

            String line = value.toString();

            if (line.startsWith("receipt_id")) {
                return;
            }

            String[] fields = line.split(",");

            if (fields.length >= 4) {
                String productId = fields[1].trim();
                double quantity = Double.parseDouble(fields[2].trim());
                double price = Double.parseDouble(fields[3].trim());

                context.write(new Text(productId),
                        new DoubleWritable(quantity * price));
            }
        }
    }

    public static class RevenueReducer
            extends Reducer<Text, DoubleWritable, Text, DoubleWritable> {

        public void reduce(Text key, Iterable<DoubleWritable> values,
                           Context context)
                throws IOException, InterruptedException {

            double totalRevenue = 0.0;

            for (DoubleWritable value : values) {
                totalRevenue += value.get();
            }

            context.write(key, new DoubleWritable(totalRevenue));
        }
    }

    public static void main(String[] args) throws Exception {

        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "Product Revenue Analysis");

        job.setJarByClass(ProductRevenue.class);
        job.setMapperClass(RevenueMapper.class);
        job.setReducerClass(RevenueReducer.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(DoubleWritable.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
