import java.io.IOException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.MultipleInputs;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class ProductCategoryRevenue {

    public static class GoodsMapper
            extends Mapper<Object, Text, Text, Text> {

        public void map(Object key, Text value, Context context)
                throws IOException, InterruptedException {

            String line = value.toString();

            if (line.startsWith("product_id")) {
                return;
            }

            String[] fields = line.split(",");

            if (fields.length >= 4) {
                context.write(new Text(fields[0].trim()),
                        new Text("CATEGORY:" + fields[2].trim()));
            }
        }
    }

    public static class ItemsMapper
            extends Mapper<Object, Text, Text, Text> {

        public void map(Object key, Text value, Context context)
                throws IOException, InterruptedException {

            String line = value.toString();

            if (line.startsWith("receipt_id")) {
                return;
            }

            String[] fields = line.split(",");

            if (fields.length >= 4) {
                double quantity = Double.parseDouble(fields[2].trim());
                double price = Double.parseDouble(fields[3].trim());

                context.write(new Text(fields[1].trim()),
                        new Text("REVENUE:" + (quantity * price)));
            }
        }
    }

    public static class ProductJoinReducer
            extends Reducer<Text, Text, Text, DoubleWritable> {

        public void reduce(Text key, Iterable<Text> values,
                           Context context)
                throws IOException, InterruptedException {

            String category = null;
            double revenue = 0.0;

            for (Text value : values) {
                String data = value.toString();

                if (data.startsWith("CATEGORY:")) {
                    category = data.substring(9);
                } else if (data.startsWith("REVENUE:")) {
                    revenue += Double.parseDouble(data.substring(8));
                }
            }

            if (category != null) {
                context.write(new Text(category),
                        new DoubleWritable(revenue));
            }
        }
    }

    public static class CategoryMapper
            extends Mapper<Object, Text, Text, DoubleWritable> {

        public void map(Object key, Text value, Context context)
                throws IOException, InterruptedException {

            String[] fields = value.toString().split("\\t");

            if (fields.length == 2) {
                context.write(new Text(fields[0]),
                        new DoubleWritable(
                                Double.parseDouble(fields[1])));
            }
        }
    }

    public static class CategoryReducer
            extends Reducer<Text, DoubleWritable, Text, DoubleWritable> {

        public void reduce(Text key, Iterable<DoubleWritable> values,
                           Context context)
                throws IOException, InterruptedException {

            double total = 0.0;

            for (DoubleWritable value : values) {
                total += value.get();
            }

            context.write(key, new DoubleWritable(total));
        }
    }

    public static void main(String[] args) throws Exception {

        if (args.length != 3) {
            System.err.println(
                "Usage: ProductCategoryRevenue <goods> <items> <output>");
            System.exit(2);
        }

        Configuration conf = new Configuration();

        Path goods = new Path(args[0]);
        Path items = new Path(args[1]);
        Path temp = new Path(args[2] + "-temp");
        Path output = new Path(args[2]);

        Job job1 = Job.getInstance(conf, "Join Products and Calculate Revenue");
        job1.setJarByClass(ProductCategoryRevenue.class);

        MultipleInputs.addInputPath(job1, goods,
                TextInputFormat.class, GoodsMapper.class);
        MultipleInputs.addInputPath(job1, items,
                TextInputFormat.class, ItemsMapper.class);

        job1.setReducerClass(ProductJoinReducer.class);
        job1.setMapOutputKeyClass(Text.class);
        job1.setMapOutputValueClass(Text.class);
        job1.setOutputKeyClass(Text.class);
        job1.setOutputValueClass(DoubleWritable.class);

        FileOutputFormat.setOutputPath(job1, temp);

        if (!job1.waitForCompletion(true)) {
            System.exit(1);
        }

        Job job2 = Job.getInstance(conf, "Total Revenue by Category");
        job2.setJarByClass(ProductCategoryRevenue.class);
        job2.setMapperClass(CategoryMapper.class);
        job2.setReducerClass(CategoryReducer.class);

        job2.setMapOutputKeyClass(Text.class);
        job2.setMapOutputValueClass(DoubleWritable.class);
        job2.setOutputKeyClass(Text.class);
        job2.setOutputValueClass(DoubleWritable.class);

        FileInputFormat.addInputPath(job2, temp);
        FileOutputFormat.setOutputPath(job2, output);

        System.exit(job2.waitForCompletion(true) ? 0 : 1);
    }
}
