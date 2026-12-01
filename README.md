# Facebook-Posts-to-PDF
-_-

## How to use

WIP

## Output
The actor outputs a report in both pdf and docx formats. There is also a "REPORT_LOGS.txt" file which contains of log of that run of the actor. If any posts could not be snipped this log will tell you that and provide you with number of posts failed, the links to those posts, and the page numbers where the posts should have been, so that you can manually insert the missed snips, fixing the report easily without the need to run the entire actor again for what might just be a couple missed posts out of hundreds or thousands. 

**Log file examples**    
<img width="396" height="142" alt="image" src="https://github.com/user-attachments/assets/3ab77a59-b154-41be-8d81-f853536e7f45" />


## How it works

1. Take an URL to a Facebook profile and sends it to the `apify/facebook-posts-scraper` actor to scrape a chosen number of posts or posts dating back to chosen date.
2. With the post links obtained from `apify/facebook-posts-scraper` starts `apify/facebook-photos-scraper` and downloads any additional images that may have been included in the posts, which the `apify/facebook-posts-scraper` actor did not preserve (it can only capture the first 5 photos itself)
3. Maintains a manifold of all posts and snips so that they can be properly ordered within the report with their associated link(s) and all additional image(s)
4. Takes the links from the `apify/facebook-posts-scraper` actor and forwards them to the `hpbt/website-screenshot-pdf` actor to obtain snips of all of the posts and a snip of the profile itself.
   1. Implements the below custom CSS as part of the input options for this actor to work around the Facebook Login pop-up that appears and obscures posts when not logged in to an account.
```CSS
   /* Hide Facebook login popup */
[role="dialog"]:has(input[type="password"]) {
    display: none !important;
}

/* Hide the translucent backdrop */
div:has(> div:first-child:empty):has(#login_popup_cta_form) > div:first-child:empty {
    display: none !important;
}

/* Remove additional overlay tint */
:root {
    --always-light-overlay: transparent !important;
    --always-dark-overlay: transparent !important;
}
```
5. Forwards all obtained snips, images, and the report manifold to our `hironewf/facebook-png-to-pdf` actor to compile the findings into a doxc and pdf report.
6. Outputs this final report in the `Storage` section of the `hironewf/facebook-posts-to-pdf` actor once it is completed. 

### Additional Features
* Timeout handling
* Logging
* Input validation
* Error handling & error/failed post log



