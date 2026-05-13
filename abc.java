package Abhishek13;

import java.io.IOException;
import java.text.SimpleDateFormat;
import java.util.Date;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;

import org.apache.hadoop.io.*;

import org.apache.hadoop.mapreduce.*;

import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class abc {

    // ===========================
    // MAPPER
    // ===========================

    public static class LoginMapper
            extends Mapper<LongWritable, Text,
            Text, LongWritable> {

        private Text user = new Text();

        private LongWritable durationWritable =
                new LongWritable();

        public void map(LongWritable key,
                        Text value,
                        Context context)
                throws IOException, InterruptedException {

            try {

                String line = value.toString();

                // Skip header
                if(line.startsWith("MAC"))
                    return;

                String[] parts = line.split(",");

                /*
                    parts[1] -> IP Address
                    parts[5] -> Login Time
                    parts[7] -> Logout Time
                */

                String ip = parts[1];

                String loginTime = parts[5];

                String logoutTime = parts[7];

                // Date format
                SimpleDateFormat sdf =
                        new SimpleDateFormat(
                                "dd/MM/yyyy HH:mm");

                Date loginDate =
                        sdf.parse(loginTime);

                Date logoutDate =
                        sdf.parse(logoutTime);

                // Duration in minutes
                long duration =
                        (logoutDate.getTime()
                                - loginDate.getTime())
                                / (1000 * 60);

                user.set(ip);

                durationWritable.set(duration);

                // Send to reducer
                context.write(user,
                        durationWritable);

            } catch(Exception e) {

                // Ignore bad rows
            }
        }
    }


    // ===========================
    // REDUCER
    // ===========================

    public static class LoginReducer
            extends Reducer<Text,
            LongWritable,
            Text,
            LongWritable> {

        private long maxTime = 0;

        private String maxUser = "";

        public void reduce(Text key,
                           Iterable<LongWritable> values,
                           Context context)
                throws IOException,
                InterruptedException {

            long total = 0;

            // Add all durations
            for(LongWritable val : values) {

                total += val.get();
            }

            // Check maximum
            if(total > maxTime) {

                maxTime = total;

                maxUser = key.toString();
            }

            context.write(
                    new Text(maxUser),
                    new LongWritable(maxTime)
            );
        }
    }


    // ===========================
    // DRIVER
    // ===========================

    public static void main(String[] args)
            throws Exception {

        Configuration conf =
                new Configuration();

        Job job =
                Job.getInstance(conf,
                        "Maximum Login Duration");

        job.setJarByClass(
                abc.class);

        job.setMapperClass(
                LoginMapper.class);

        job.setReducerClass(
                LoginReducer.class);

        job.setOutputKeyClass(Text.class);

        job.setOutputValueClass(
                LongWritable.class);

        FileInputFormat.addInputPath(
                job,
                new Path(args[0]));

        FileOutputFormat.setOutputPath(
                job,
                new Path(args[1]));

        System.exit(
                job.waitForCompletion(true)
                        ? 0 : 1
        );
    }
}