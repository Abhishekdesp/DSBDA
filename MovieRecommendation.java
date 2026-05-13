package moviepkg;

import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;

import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;

import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class MovieRecommendation {

    // ======================
    // MAPPER
    // ======================

    public static class MovieMapper
            extends Mapper<Object, Text,
            Text, IntWritable> {

        IntWritable one = new IntWritable(1);

        public void map(Object key,
                        Text value,
                        Context context)
                throws IOException, InterruptedException {

            String line = value.toString();

            // Skip header
            if(line.startsWith("userid"))
                return;

            String parts[] = line.split(",");

            /*
                parts[0] = userid
                parts[1] = movieid
                parts[2] = rating
            */

            String movieid = parts[1];

            double rating =
                    Double.parseDouble(parts[2]);

            // Recommend only highly rated movies

            if(rating >= 4.0) {

                context.write(
                        new Text(movieid),
                        one
                );
            }
        }
    }

    // ======================
    // REDUCER
    // ======================

    public static class MovieReducer
            extends Reducer<Text, IntWritable,
            Text, IntWritable> {

        public void reduce(Text key,
                           Iterable<IntWritable> values,
                           Context context)
                throws IOException, InterruptedException {

            int sum = 0;

            for(IntWritable val : values) {

                sum += val.get();
            }

            context.write(
                    key,
                    new IntWritable(sum)
            );
        }
    }

    // ======================
    // DRIVER
    // ======================

    public static void main(String args[])
            throws Exception {

        Configuration conf =
                new Configuration();

        Job job =
                Job.getInstance(conf,
                        "Movie Recommendation");

        job.setJarByClass(
                MovieRecommendation.class);

        job.setMapperClass(
                MovieMapper.class);

        job.setReducerClass(
                MovieReducer.class);

        job.setOutputKeyClass(Text.class);

        job.setOutputValueClass(
                IntWritable.class);

        FileInputFormat.addInputPath(
                job,
                new Path(args[0]));

        FileOutputFormat.setOutputPath(
                job,
                new Path(args[1]));

        System.exit(
                job.waitForCompletion(true)
                        ? 0 : 1);
    }
}