import java.io.IOException;
import java.text.SimpleDateFormat;
import java.util.Date;
import java.util.Locale;
import java.util.TimeZone;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class LogAnalysis {

    public static class LogMapper extends Mapper<Object, Text, Text, IntWritable> {
        private static final Pattern LOG_PATTERN = Pattern.compile(
            "^\\S+\\s+\\S+\\s+\\S+\\s+\\[([^\\]]+)\\]\\s+\"[A-Z]+\\s+([^\\s\"]+)[^\"]*\"\\s+(\\d{3})\\s+.*$"
        );

        private final Text outputKey = new Text();
        private final IntWritable one = new IntWritable(1);

        private final SimpleDateFormat inputDate =
            new SimpleDateFormat("dd/MMM/yyyy:HH:mm:ss Z", Locale.ENGLISH);
        private final SimpleDateFormat monthFormat =
            new SimpleDateFormat("yyyy-MM", Locale.ENGLISH);
        private final SimpleDateFormat hourFormat =
            new SimpleDateFormat("yyyy-MM-dd HH", Locale.ENGLISH);

        @Override
        protected void setup(Context context) {
            monthFormat.setTimeZone(TimeZone.getTimeZone("UTC"));
            hourFormat.setTimeZone(TimeZone.getTimeZone("UTC"));
        }

        @Override
        public void map(Object key, Text value, Context context)
                throws IOException, InterruptedException {
            Matcher matcher = LOG_PATTERN.matcher(value.toString());

            if (!matcher.matches()) {
                context.getCounter("LOG_ANALYSIS", "INVALID_LINES").increment(1);
                return;
            }

            try {
                Date date = inputDate.parse(matcher.group(1));
                String endpoint = matcher.group(2).split("\\?", 2)[0];
                int status = Integer.parseInt(matcher.group(3));

                // Count all non-2XX responses by HTTP status code.
                if (status < 200 || status >= 300) {
                    outputKey.set("NON_2XX|" + status);
                    context.write(outputKey, one);
                }

                // Count endpoints for successful 2XX responses only.
                if (status >= 200 && status < 300) {
                    outputKey.set("ENDPOINT|" + endpoint);
                    context.write(outputKey, one);
                }

                // Count all requests made during 2022, regardless of status.
                String yearMonth = monthFormat.format(date);
                if (yearMonth.startsWith("2022-")) {
                    outputKey.set("MONTH|" + yearMonth);
                    context.write(outputKey, one);

                    outputKey.set("HOUR|" + hourFormat.format(date));
                    context.write(outputKey, one);
                }
            } catch (Exception e) {
                context.getCounter("LOG_ANALYSIS", "INVALID_LINES").increment(1);
            }
        }
    }

    public static class SumReducer extends Reducer<Text, IntWritable, Text, IntWritable> {
        private final IntWritable result = new IntWritable();

        @Override
        public void reduce(Text key, Iterable<IntWritable> values, Context context)
                throws IOException, InterruptedException {
            int sum = 0;
            for (IntWritable value : values) {
                sum += value.get();
            }
            result.set(sum);
            context.write(key, result);
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("Usage: LogAnalysis <input path> <output path>");
            System.exit(2);
        }

        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "HTTP Log File Analysis");

        job.setJarByClass(LogAnalysis.class);
        job.setMapperClass(LogMapper.class);
        job.setCombinerClass(SumReducer.class);
        job.setReducerClass(SumReducer.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(IntWritable.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
