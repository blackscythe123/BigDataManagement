import java.io.IOException;
import java.util.TreeSet;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.input.FileSplit;

public class InvertedIndex {

    // MAPPER: Emit each word with its source filename
    public static class IndexMapper
            extends Mapper<Object, Text, Text, Text> {

        private Text word = new Text();
        private Text filename = new Text();

        public void map(Object key, Text value, Context context)
                throws IOException, InterruptedException {

            FileSplit fileSplit = (FileSplit) context.getInputSplit();
            filename.set(fileSplit.getPath().getName());

            String line = value.toString().toLowerCase();
            line = line.replaceAll("[^\\p{L}\\p{N}]+", " ");

            String[] words = line.trim().split("\\s+");

            for (String token : words) {
                if (!token.isEmpty()) {
                    word.set(token);
                    context.write(word, filename);
                }
            }
        }
    }

    // REDUCER: Remove duplicate filenames for each word
    public static class IndexReducer
            extends Reducer<Text, Text, Text, Text> {

        public void reduce(Text key, Iterable<Text> values,
                           Context context)
                throws IOException, InterruptedException {

            TreeSet<String> documents = new TreeSet<>();

            for (Text value : values) {
                String[] names = value.toString().split(",");

                for (String name : names) {
                    if (!name.trim().isEmpty()) {
                        documents.add(name.trim());
                    }
                }
            }

            context.write(key, new Text(String.join(", ", documents)));
        }
    }

    // DRIVER
    public static void main(String[] args) throws Exception {

        if (args.length != 2) {
            System.err.println("Usage: InvertedIndex <input> <output>");
            System.exit(2);
        }

        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "Inverted Index Construction");

        job.setJarByClass(InvertedIndex.class);
        job.setMapperClass(IndexMapper.class);

        // Combiner performs local duplicate removal
        job.setCombinerClass(IndexReducer.class);

        job.setReducerClass(IndexReducer.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
