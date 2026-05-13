package pkg;
import java.io.IOException;
import java.util.*;

import org.apache.hadoop.conf.*;
import org.apache.hadoop.fs.Path;

import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.*;

import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;


public class WordCount {

	public static class WordMapper extends Mapper<LongWritable,Text,Text,LongWritable>
	{
		Text word=new Text();
		LongWritable one=new LongWritable(1);
		
		public void map(LongWritable key,Text value,Context context) throws IOException,InterruptedException
		{
			String line=value.toString();
			String words[]=line.split(" ");
			
			for(String w:words)
			{
				word.set(w.toLowerCase());
				context.write(word, one);
			}
		}
	}
	
	public static class WordReducer extends Reducer<Text ,LongWritable,Text,LongWritable>
	{
		public void reduce (Text word,Iterable<LongWritable> i,Context context) throws IOException,InterruptedException
		{
			long sum=0;
			
			for(LongWritable iterate:i)
			{
				sum=sum+iterate.get();
			}
			
			context.write(word,new LongWritable(sum));
		}
	}
	
	public static void main(String args[]) throws Exception
	{
		Configuration conf=new Configuration();
		
		Job job=Job.getInstance(conf,"Word Count");
		
		job.setJarByClass(WordCount.class);
		
		job.setMapperClass(WordMapper.class);
		job.setReducerClass(WordReducer.class);
		
		job.setOutputKeyClass(Text.class);
		job.setOutputValueClass(LongWritable.class);
		
		FileInputFormat.addInputPath(job, new Path(args[0]));
		FileOutputFormat.setOutputPath(job, new Path(args[1]));
		
		System.exit(job.waitForCompletion(true)?1:0);
	}
}
