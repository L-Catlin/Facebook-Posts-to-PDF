# Facebook-Posts-to-PDF
-_-

## How to use

WIP

## Output
The actor outputs a report in both pdf and docx formats. There is also a "REPORT_LOGS.txt" file which contains of log of that run of the actor. If any posts could not be snipped this log will tell you that and provide you with number of posts failed, the links to those posts, and the page numbers where the posts should have been, so that you can manually insert the missed snips, fixing the report easily without the need to run the entire actor again for what might just be a couple missed posts out of hundreds or thousands. 

**Log file examples**    
<img width="396" height="142" alt="image" src="https://github.com/user-attachments/assets/3ab77a59-b154-41be-8d81-f853536e7f45" />


## How it works

### High level overview

1. Takes an URL to a Facebook profile and sends it to the `apify/facebook-posts-scraper` actor to scrape a chosen number of posts or posts dating back to chosen date.
2. With the post links obtained from `apify/facebook-posts-scraper` starts `apify/facebook-photos-scraper` and downloads any additional images that may have been included in the posts, which the `apify/facebook-posts-scraper` actor did not preserve (it can only capture the first 5 photos itself)
3. Maintains a manifold of all posts and snips so that they can be properly ordered within the report with their associated link(s) and all additional image(s)
5. Takes the links from the `apify/facebook-posts-scraper` actor and forwards them to the `hpbt/website-screenshot-pdf` actor to obtain snips of all of the posts and a snip of the profile itself.
   1. Implements the below custom CSS as part of the input options for this actor to work around the Facebook Login pop-up that appears and obscures posts when not logged in to an account.
5. Forwards all obtained snips, images, and the report manifold to our `hironewf/facebook-png-to-pdf` actor to compile the findings into a doxc and pdf report.
6. Outputs this final report in the `Storage` section of the `hironewf/facebook-posts-to-pdf` actor once it is completed. 

### The Custom CSS

When trying to access Facebook posts while not logged (as all of the actors do) often a popup to log in will show up and block visibility to the profile or post we are trying to access and snip.

<img width="975" height="1235" alt="image" src="https://github.com/user-attachments/assets/68b2257f-7253-4327-bef4-44643ca2e727" />

This popup has two parts. 1, the login form itself and 2, the grayed out background. Both of these must be removed so that we can snip the post in question. The `hpbt/website-screenshot-pdf` actor that we are using to take the snips of social media posts and profiles has some built in options for this in its "Clean-up" settings. 

<img width="819" height="481" alt="image" src="https://github.com/user-attachments/assets/ced3bd00-ce93-47ab-bc77-8551ba6726fb" />

Here there are built in options to hide cookie banners and chat widget, but nothing so advanced as to hide the entire Facebook login popups. It does, however, give us the option to run our own Custom CSS on every page loaded before it is snipped. After much trial and error the below code removes both portions of this popup and allows us to snip the content unimpeded. It should be noted that how these popups work could change with an update to Facebook causing this workaround to break, but for now it works perfectly. 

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
The same post with the popup removed. 
<img width="975" height="1194" alt="image" src="https://github.com/user-attachments/assets/f86665f0-a9dc-492a-b8c8-6f8a73176b81" />

A new problem arose which required more custom CSS, however. When attempting to snip Reels specifically, their longer nature required scrolling down on the posts themselves to capture all of the required content, which our screenshot actor struggled to do on its own. The problem was that the container which is accessed by the screenshot actor to snip the content limits the scrolling of the browser in favor of just enabling scrolling within Facebook itself. For a normal user this wouldn't be a problem at all, but for us it meant that we need to re-enable this scrolling within the browser to be able to capture the entirety of Reels (or other posts which required scrolling to see all of the content.) The below CSS makes the necessary changes to the containers while still keeping our removal of the Facebook login popups as well. It should be noted that this is all here purely for documentation sake and that all of these options and code is built-in the custom actor(s) themselves, they will pass the custom CSS and other information over to other actors as needed and no settings outside of those within the 'master actor' of sorts, `hironewf/facebook-posts-to-pdf`, should need to be touched by an end user. 

```CSS
/* Existing login overlay handling */
[role="dialog"]:has(input[type="password"]) {
    display: none !important;
}

div:has(> div:first-child:empty):has(#login_popup_cta_form) > div:first-child:empty {
    display: none !important;
}

:root {
    --always-light-overlay: transparent !important;
    --always-dark-overlay: transparent !important;
}

/* Expand the outer dialog container */
div:has(> [role="dialog"] video):not(:has(> [role="dialog"] input[type="password"])) {
    height: auto !important;
    max-height: none !important;
    flex-shrink: 0 !important;
}

/* Remove clipping from the dialog's immediate child */
[role="dialog"]:has(video):not(:has(input[type="password"])) > div {
    overflow: visible !important;
}

/* Expand the inner dialog wrapper */
[role="dialog"]:has(video):not(:has(input[type="password"])) > div > div > div {
    height: auto !important;
    max-height: none !important;
    flex-shrink: 0 !important;
}

/* Expand the independently scrollable post container */
[role="dialog"]:has(video):not(:has(input[type="password"])) > div > div > div > div:nth-child(2) {
    overflow: visible !important;
    height: auto !important;
    max-height: none !important;
    flex-shrink: 0 !important;
}
```

### Additional Features
* Timeout handling
* Logging
* Input validation
* Error handling & error/failed post log



