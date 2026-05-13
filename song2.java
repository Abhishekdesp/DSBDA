package pkg;
import java.io.IOException;
import java.util.*;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;

import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.*;

import org.apache.hadoop.mapreduce.lib.input.*;
import org.apache.hadoop.mapreduce.lib.output.*;

public class song {

	public static class MusicMapper extends Mapper<Object,Text,Text,Text>
	{
		public void map(Object key,Text value,Context context) throws IOException,InterruptedException
		{
			String line=value.toString();
			
			if(line.startsWith("UserId"))
			{
				return;
			}
			
			String [] data=line.split(",");
			
			String userId=data[0];
			String radio=data[3];
			String skip=data[4];
			
			context.write(new Text(userId),new Text(radio+","+skip));
		}
	}
	
	public static class MusicReducer extends Reducer<Text,Text,Text,Text>
	{
		public void reduce(Text key,Iterable<Text> value,Context context) throws IOException,InterruptedException
		{
			int totalRadio=0;
			int totalSkip=0;
			
			for(Text val:value)
			{
				String data[]=val.toString().split(",");
				totalRadio+=Integer.parseInt(data[0]);
				totalSkip=Integer.parseInt(data[1]);
			}
			
			context.write(key,new Text("Radio="+totalRadio+" Skip="+totalSkip));
		}
	}
	
	public static void main(String args[])  throws Exception
	{
		Configuration conf=new Configuration();
		
		Job job=Job.getInstance(conf,"Music2");
		
		job.setJarByClass(song.class);
		
		job.setMapperClass(MusicMapper.class);
		job.setReducerClass(MusicReducer.class);
		
		job.setOutputKeyClass(Text.class);
		job.setOutputKeyClass(Text.class);
		
		FileInputFormat.addInputPath(job,new Path(args[0]));
		FileOutputFormat.setOutputPath(job, new Path(args[1]));
		
		System.exit(job.waitForCompletion(true)?0:1);
		
	}
}
